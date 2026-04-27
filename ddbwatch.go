package ddbwatch

import (
	"context"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

const defaultWatchBufferSize = 16
const defaultPollInterval = 250 * time.Millisecond
const defaultStreamRefreshInterval = 15 * time.Second

// Client watches DynamoDB tables and publishes stream batches over channels.
type Client struct {
	dynamoDB *dynamodb.Client
	streams  *dynamodbstreams.Client
}

// Option configures a Client.
type Option interface {
	applyClient(*clientOptions)
}

type optionFunc func(*clientOptions)

func (fn optionFunc) applyClient(opts *clientOptions) {
	fn(opts)
}

type clientOptions struct {
	dynamoDB *dynamodb.Client
	streams  *dynamodbstreams.Client
}

// WithDynamoDBClient injects the DynamoDB client used by ddbwatch.
func WithDynamoDBClient(client *dynamodb.Client) Option {
	return optionFunc(func(opts *clientOptions) {
		opts.dynamoDB = client
	})
}

// WithDynamoDBStreamsClient injects the DynamoDB Streams client used by ddbwatch.
func WithDynamoDBStreamsClient(client *dynamodbstreams.Client) Option {
	return optionFunc(func(opts *clientOptions) {
		opts.streams = client
	})
}

// NewFromConfig constructs a watch client from an AWS SDK v2 config.
func NewFromConfig(cfg aws.Config, opts ...Option) (*Client, error) {
	options := clientOptions{}
	for _, opt := range opts {
		opt.applyClient(&options)
	}

	client := &Client{
		dynamoDB: options.dynamoDB,
		streams:  options.streams,
	}

	if client.dynamoDB == nil {
		client.dynamoDB = dynamodb.NewFromConfig(cfg)
	}

	if client.streams == nil {
		client.streams = dynamodbstreams.NewFromConfig(cfg)
	}

	return client, nil
}

// WatchOption configures a table watch.
type WatchOption interface {
	applyWatch(*watchOptions)
}

type watchOptionFunc func(*watchOptions)

func (fn watchOptionFunc) applyWatch(opts *watchOptions) {
	fn(opts)
}

type watchOptions struct {
	bufferSize            int
	pollInterval          time.Duration
	streamRefreshInterval time.Duration
}

// WithBufferSize sets the number of WatchResponse values buffered on the
// channel returned by Watch.
func WithBufferSize(size int) WatchOption {
	return watchOptionFunc(func(opts *watchOptions) {
		if size < 0 {
			size = 0
		}
		opts.bufferSize = size
	})
}

// WithPollInterval sets how often Watch polls shards for new records. The
// default is 250 milliseconds, matching the AWS Lambda service's documented
// polling cadence for DynamoDB Streams.
func WithPollInterval(interval time.Duration) WatchOption {
	return watchOptionFunc(func(opts *watchOptions) {
		if interval <= 0 {
			interval = defaultPollInterval
		}
		opts.pollInterval = interval
	})
}

// WithStreamRefreshInterval sets how often Watch refreshes the shard list from
// DynamoDB Streams. The default is 15 seconds.
func WithStreamRefreshInterval(interval time.Duration) WatchOption {
	return watchOptionFunc(func(opts *watchOptions) {
		if interval <= 0 {
			interval = defaultStreamRefreshInterval
		}
		opts.streamRefreshInterval = interval
	})
}

// WatchResponse is a batched watch result delivered over a watch channel.
type WatchResponse struct {
	Records []streamtypes.Record
	Err     error
}

// Watch starts watching the named table and returns a response channel.
//
// Batched records are delivered on the channel, and terminal errors are sent as
// a final response before the channel closes.
func (c *Client) Watch(ctx context.Context, table string, opts ...WatchOption) <-chan WatchResponse {
	options := watchOptions{
		bufferSize:            defaultWatchBufferSize,
		pollInterval:          defaultPollInterval,
		streamRefreshInterval: defaultStreamRefreshInterval,
	}
	for _, opt := range opts {
		opt.applyWatch(&options)
	}

	w := &watcher{
		client:                c,
		ctx:                   ctx,
		pollInterval:          options.pollInterval,
		table:                 table,
		streamRefreshInterval: options.streamRefreshInterval,
		shards:                make(map[string]struct{}),
		shardItersCh:          make(chan []*string),
		out:                   make(chan WatchResponse, options.bufferSize),
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		w.watchStream()
	}()

	go func() {
		defer wg.Done()
		w.watchShards()
	}()

	go func() {
		wg.Wait()
		close(w.out)
	}()

	return w.out
}
