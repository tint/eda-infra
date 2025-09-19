# NATS JetStream Example

This example demonstrates how to build an event-driven architecture using NATS JetStream with the EDA infrastructure library's pull-based consumer model.

## Features Demonstrated

- **Event Publishing**: Publishing domain events to JetStream streams with acknowledgments
- **Pull-based Consumption**: Using pull consumers for reliable message processing
- **Event Routing**: Routing different event types to appropriate handlers
- **Health Monitoring**: Comprehensive health checks for all components
- **Statistics**: Real-time statistics for publishers and consumers
- **Error Handling**: Robust error handling with retries and negative acknowledgments
- **Graceful Shutdown**: Clean shutdown with final statistics reporting

## Domain Model

The example simulates an e-commerce system with the following domain events:

- **UserRegistered**: When a new user signs up
- **OrderPlaced**: When an order is created
- **PaymentProcessed**: When payment is confirmed
- **OrderShipped**: When order is sent to customer

## Prerequisites

### NATS Server with JetStream

Start NATS server with JetStream enabled:

```bash
# Using Docker
docker run -p 4222:4222 nats:latest -js

# Or using Docker Compose (create docker-compose.yml)
version: '3.8'
services:
  nats:
    image: nats:latest
    ports:
      - "4222:4222"
      - "8222:8222"
    command: ["--jetstream", "--http_port=8222"]
```

### Verify JetStream is Running

```bash
# Install NATS CLI
go install github.com/nats-io/natscli/nats@latest

# Check server info
nats server info

# Check JetStream status
nats server check jetstream
```

## Running the Example

1. **Start NATS server** (see prerequisites above)

2. **Run the example**:
```bash
cd examples-new/jetstream-example
cargo run
```

3. **Watch the output**: The example will run for 60 seconds showing:
   - Event publishing every 2 seconds
   - Real-time event processing
   - Health checks every 15 seconds
   - Statistics reports every 10 seconds

## Expected Output

```
🚀 Starting NATS JetStream EDA Example
📋 Configuration validated successfully
📊 Health Check Status: Healthy
📤 Creating event publisher
📥 Creating event subscriber
🏃 All tasks started, running example for 60 seconds...

📤 Publisher started
📥 Consumer started
🏥 Health monitor started
📈 Statistics reporter started
🔄 Consumer listening for events...

✅ Published UserRegistered (seq: 1)
📨 Received event: UserRegistered from subject: ecommerce.users.registered
Processing user registration user_id=...
✅ Event processed and acknowledged

💚 System health: Healthy
📊 JetStream stats: 1 streams, 1 consumers

📊 Statistics Report:
   📤 Publisher: 15 published (15 successful, 0 failed), avg latency: 2.34ms
   📥 Subscriber: 15 received, 15 processed (0 failed), avg processing: 125.67ms
   💾 Data transferred: 12.45 KB
```

## Configuration

The example uses the following JetStream configuration:

```rust
let config = JetStreamConfig::new("nats://127.0.0.1:4222")
    .with_stream("ecommerce-events")        // Stream name
    .with_subject("ecommerce.>")            // Subject pattern
    .with_consumer("ecommerce-processor")   // Consumer name
    .with_batch_size(10);                   // Pull batch size
```

## Architecture Overview

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────────┐
│   Publisher     │───▶│  NATS JetStream  │───▶│   Pull Consumer     │
│   (Events)      │    │     (Stream)     │    │   (Processing)      │
└─────────────────┘    └──────────────────┘    └─────────────────────┘
                                │
                                ▼
                       ┌──────────────────┐
                       │ Health Monitor   │
                       │ (Diagnostics)    │
                       └──────────────────┘
```

## Key Components

### 1. Event Publisher
- Publishes events with headers and metadata
- Supports batch publishing
- Tracks publishing statistics
- Handles connection failures

### 2. Pull Consumer
- Uses pull-based consumption model
- Processes events in batches
- Manual acknowledgment control
- Supports different ack strategies (ack, nak, term)

### 3. Health Monitor
- Connection health checks
- JetStream account status
- Stream and consumer monitoring
- Performance metrics collection

### 4. Event Handlers
- Type-safe event routing
- Asynchronous processing
- Error handling and retries
- Business logic simulation

## Pull Consumer Benefits

The example demonstrates the advantages of pull-based consumption:

- **Flow Control**: Consumer controls the rate of message processing
- **Backpressure**: Natural backpressure handling when consumer is busy
- **Batch Processing**: Efficient batch message retrieval
- **Scalability**: Multiple consumers can pull from the same stream
- **Reliability**: Messages are not lost if consumer goes down

## Customization

You can modify the example to:

1. **Add new event types**: Define new domain events and handlers
2. **Change subjects**: Use different subject hierarchies
3. **Adjust timing**: Modify publishing intervals and processing delays
4. **Add authentication**: Include NATS credentials
5. **Enable persistence**: Configure stream retention policies

## Monitoring

The example includes comprehensive monitoring:

- **Publisher Metrics**: Messages sent, success/failure rates, latency
- **Consumer Metrics**: Messages processed, processing times, errors
- **Health Checks**: Connection status, JetStream availability, stream health
- **System Metrics**: Memory usage, performance statistics

## Error Scenarios

The example handles various error scenarios:

- **Connection failures**: Automatic reconnection
- **Processing errors**: Negative acknowledgments and retries  
- **Serialization errors**: Graceful error handling
- **Stream/consumer not found**: Automatic creation
- **Timeout errors**: Configurable timeouts with retries

## Production Considerations

When adapting this example for production:

1. **Clustering**: Use NATS clusters for high availability
2. **Persistence**: Configure appropriate retention policies
3. **Monitoring**: Integrate with monitoring systems (Prometheus, etc.)
4. **Security**: Enable TLS and authentication
5. **Resource limits**: Set appropriate limits on streams and consumers
6. **Observability**: Add distributed tracing and structured logging

## Further Reading

- [NATS JetStream Documentation](https://docs.nats.io/jetstream)
- [Event-Driven Architecture Patterns](https://martinfowler.com/articles/201701-event-driven.html)
- [CQRS and Event Sourcing](https://docs.microsoft.com/en-us/azure/architecture/patterns/cqrs)