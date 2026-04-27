# ddbwatch

`ddbwatch` is a small Go library for consuming DynamoDB Streams through a channel-based API.

It is built on the AWS SDK for Go v2 and is intended to make it easy to start watching a table without wiring the Streams APIs together yourself.

## Install

```bash
go get github.com/YTwTJ/ddbwatch@latest
```

## Requirements

- Go 1.24+
- A DynamoDB table with Streams enabled
- AWS credentials with permission to call:
  - `dynamodb:DescribeTable`
  - `dynamodbstreams:DescribeStream`
  - `dynamodbstreams:GetShardIterator`
  - `dynamodbstreams:GetRecords`

## Quick Start

```go
package main

import (
	"context"
	"log"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/YTwTJ/ddbwatch"
)

func main() {
	ctx := context.Background()

	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		log.Fatal(err)
	}

	client, err := ddbwatch.NewFromConfig(cfg)
	if err != nil {
		log.Fatal(err)
	}

	ch := client.Watch(ctx, "table_name")
	for resp := range ch {
		if resp.Err != nil {
			log.Printf("watch error: %v", resp.Err)
			continue
		}

		for _, rec := range resp.Records {
			log.Printf("event=%s keys=%v", rec.EventName, rec.Dynamodb.Keys)
		}
	}
}
```

## Table Identifier

`Watch` accepts the same table identifier used by `DescribeTable`, so you can pass either:

- a table name, such as `"table_name"`
- a table ARN

## Behavior

- Records are delivered in batches through the returned channel.
- Errors are delivered on the same channel as `WatchResponse{Err: ...}`.
- The initial shard scan starts from the latest position, so you typically start the watcher before writing new items.

## Advanced Options

```go
import "time"

ch := client.Watch(
	ctx,
	"table_name",
	ddbwatch.WithBufferSize(32),
	ddbwatch.WithPollInterval(250*time.Millisecond),
	ddbwatch.WithStreamRefreshInterval(15*time.Second),
)
```

Available watch options:

- `WithBufferSize(size int)`
  - Sets the response channel buffer size.
- `WithPollInterval(interval time.Duration)`
  - Sets how often shards are polled for new records.
  - Default: `250ms`
- `WithStreamRefreshInterval(interval time.Duration)`
  - Sets how often shard topology is refreshed from DynamoDB Streams.
  - Default: `15s`

## Custom AWS Clients

If you already manage AWS SDK clients yourself, you can inject them when constructing the watcher client:

```go
ddbwatch.NewFromConfig(
	cfg,
	ddbwatch.WithDynamoDBClient(dynamoDBClient),
	ddbwatch.WithDynamoDBStreamsClient(streamsClient),
)
```

## License

MIT
