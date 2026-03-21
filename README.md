# Bento AISStream Input Plugin

This repository contains a custom input plugin for [Bento](https://github.com/warpstreamlabs/bento) that connects to the [aisstream.io](https://aisstream.io/) WebSocket API. It allows you to ingest real-time Automatic Identification System (AIS) ship tracking data directly into your Bento pipelines.

## Features

* **Native WebSocket Streaming**: Connects directly to the aisstream.io WebSocket and streams JSON payloads into Bento.
* **Geographical Filtering**: Supports configuring multiple bounding boxes to only stream ships in specific areas of the world.
* **Message & Ship Filtering**: Filter by specific AIS message types (e.g., `PositionReport`) or specific Ship MMSI numbers.
* **Fault Tolerant**: Automatically handles WebSocket disconnects and seamlessly reconnects and re-subscribes.

## Build Instructions

To build a custom Bento binary that includes this plugin, ensure your `main.go` imports the plugin package:

```go
package main

import (
	"context"
	"github.com/warpstreamlabs/bento/public/service"

	// Import standard bento components
	_ "github.com/warpstreamlabs/bento/public/components/all"

  "github.com/akhenakh/bento-aisstream/ais"
)

func main() {
	service.RunCLI(context.Background())
}
```

Fetch the dependencies and build the binary:

```bash
go build .
```

## Configuration Reference

The `aisstream` input can be configured with the following fields:

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `api_key` | string | **Required** | Your aisstream.io API key. Use `${AISSTREAM_API_KEY}` to read from environment variables. |
| `url` | string | `wss://stream.aisstream.io/v0/stream` | The WebSocket URL for aisstream.io. |
| `bounding_boxes` | list | Entire world | A list of bounding boxes. Each box requires `min_lat`, `min_lon`, `max_lat`, `max_lon`. |
| `filter_message_types` | list | `[]` | List of specific AIS message types to subscribe to (e.g., `["PositionReport", "ShipStaticData"]`). |
| `filters_ship_mmsi` | list | `[]` | List of specific Ship MMSI strings to track. |

## Example Usage

Create a `config.yaml` file to define your pipeline. In this example, we track all `PositionReport` messages globally, extract specific fields using Bento's `mapping` processor, and print them to the console.

```yaml
input:
  aisstream:
    api_key: "${AISSTREAM_API_KEY}"
    bounding_boxes:
      - min_lat: -90.0
        min_lon: -180.0
        max_lat: 90.0
        max_lon: 180.0
    filter_message_types:
      - "PositionReport"

pipeline:
  processors:
    # Manipulate the raw AIS JSON payload using Bloblang
    - mapping: |
        root = {
          "mmsi": this.Message.PositionReport.UserID,
          "ship_name": this.MetaData.ShipName | "Unknown",
          "latitude": this.Message.PositionReport.Latitude,
          "longitude": this.Message.PositionReport.Longitude,
        }

output:
  stdout:
    codec: lines
```

### Running the Pipeline

Run the compiled binary and pass in your API key via an environment variable:

```bash
export AISSTREAM_API_KEY="your_api_key_here"
./bento-aisstream -c config.yaml
```

**Example Output:**
```json
{"latitude":29.28821,"longitude":-89.96783,"mmsi":366999958,"ship_name":"Unknown"}
{"latitude":51.94436,"longitude":4.13524,"mmsi":244010372,"ship_name":"CORAL ALICIA"}
{"latitude":35.0831,"longitude":129.0435,"mmsi":440114750,"ship_name":"Unknown"}
```
