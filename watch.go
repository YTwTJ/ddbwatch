package ddbwatch

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

type watcher struct {
	client                *Client
	ctx                   context.Context
	pollInterval          time.Duration
	table                 string
	streamRefreshInterval time.Duration
	out                   chan WatchResponse

	shards                 map[string]struct{}
	shardItersCh           chan []*string
	firstShardScanComplete bool
}

func (w *watcher) watchStream() {
	shardsTicker := time.NewTicker(w.streamRefreshInterval)
	defer shardsTicker.Stop()

	w.updateShards()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-shardsTicker.C:
			w.updateShards()
		}
	}
}

func (w *watcher) watchShards() {
	recordsTicker := time.NewTicker(w.pollInterval)
	defer recordsTicker.Stop()

	shardIters := []*string{}
	for {
		select {
		case <-w.ctx.Done():
			return
		case newShardIters := <-w.shardItersCh:
			shardIters = append(shardIters, newShardIters...)
		case <-recordsTicker.C:
			nextShardIters := make([]*string, 0)
			// TODO: consider parallelizing GetRecords calls across shards if the number of shards is large
			for _, shardIter := range shardIters {
				// TODO: is there a rate limit
				iterOutput, err := w.client.streams.GetRecords(w.ctx, &dynamodbstreams.GetRecordsInput{
					ShardIterator: shardIter,
				})
				// TODO: consider retry on transient errors
				if err != nil {
					if w.ctx.Err() != nil {
						return
					}
					w.sendErr(err)
					continue
				}
				if iterOutput == nil {
					continue
				}
				if len(iterOutput.Records) > 0 {
					select {
					case <-w.ctx.Done():
						return
					case w.out <- WatchResponse{Records: iterOutput.Records}:
					}
				}
				if iterOutput.NextShardIterator != nil {
					nextShardIters = append(nextShardIters, iterOutput.NextShardIterator)
				}
			}
			shardIters = nextShardIters
		}
	}
}

func (w *watcher) updateShards() {
	// obtain latest stream ARN
	tableOutput, err := w.client.dynamoDB.DescribeTable(w.ctx, &dynamodb.DescribeTableInput{
		TableName: aws.String(w.table),
	})
	if err != nil {
		if w.ctx.Err() != nil {
			return
		}
		w.sendErr(err)
		return
	}
	if tableOutput.Table == nil || tableOutput.Table.LatestStreamArn == nil {
		if w.ctx.Err() != nil {
			return
		}
		w.sendErr(errors.New("table has no stream"))
		return
	}
	streamArn := tableOutput.Table.LatestStreamArn

	// find new shards
	var lastShardID *string
	newShards := make([]*string, 0)
	for {
		streamOutput, err := w.client.streams.DescribeStream(w.ctx, &dynamodbstreams.DescribeStreamInput{
			StreamArn:             streamArn,
			ExclusiveStartShardId: lastShardID,
			Limit:                 aws.Int32(100), // TODO: make it an option
		})
		if err != nil {
			if w.ctx.Err() != nil {
				return
			}
			w.sendErr(err)
			return
		}
		if streamOutput != nil && streamOutput.StreamDescription != nil && len(streamOutput.StreamDescription.Shards) > 0 {
			for _, shard := range streamOutput.StreamDescription.Shards {
				if shard.ShardId != nil {
					if _, exists := w.shards[*shard.ShardId]; !exists {
						w.shards[*shard.ShardId] = struct{}{}
						newShards = append(newShards, shard.ShardId)
					}
				}
			}
		}
		if streamOutput == nil || streamOutput.StreamDescription == nil || streamOutput.StreamDescription.LastEvaluatedShardId == nil {
			break
		}
		lastShardID = streamOutput.StreamDescription.LastEvaluatedShardId
	}

	newShardIters := make([]*string, 0)
	for _, shard := range newShards {
		shardIterType := types.ShardIteratorTypeLatest
		if w.firstShardScanComplete {
			shardIterType = types.ShardIteratorTypeTrimHorizon
		}
		iterOutput, err := w.client.streams.GetShardIterator(w.ctx, &dynamodbstreams.GetShardIteratorInput{
			StreamArn:         streamArn,
			ShardId:           shard,
			ShardIteratorType: shardIterType,
		})
		if err != nil {
			if w.ctx.Err() != nil {
				return
			}
			w.sendErr(err)
			continue
		}
		if iterOutput != nil && iterOutput.ShardIterator != nil {
			newShardIters = append(newShardIters, iterOutput.ShardIterator)
		}
	}

	if len(newShards) > 0 {
		select {
		case <-w.ctx.Done():
		case w.shardItersCh <- newShardIters:
		}
	}

	w.firstShardScanComplete = true
}

func (w *watcher) sendErr(err error) {
	select {
	case <-w.ctx.Done():
	case w.out <- WatchResponse{Err: err}:
	}
}
