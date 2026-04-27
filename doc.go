// Package ddbwatch provides a channel-based API for consuming AWS DynamoDB
// Streams.
//
// Callers start a watch on a table and receive batched stream records over a
// channel, along with any watch errors reported as WatchResponse values.
//
// The package is built on the AWS SDK for Go v2 and accepts either a table name
// or table ARN when starting a watch.
package ddbwatch
