package plugins

import (
	"context"
	"encoding/json"
	"sync"

	aisstream "github.com/aisstream/ais-message-models/golang/aisStream"
	"github.com/gorilla/websocket"
	"github.com/warpstreamlabs/bento/public/service"
)

// Define the configuration spec for the Bento plugin
func aisstreamInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Connects to aisstream.io WebSocket and streams AIS messages.").
		Fields(
			service.NewStringField("api_key").Description("API Key for aisstream.io").Secret(),
			service.NewStringField("url").Default("wss://stream.aisstream.io/v0/stream").Description("WebSocket URL for aisstream.io"),
			service.NewObjectListField("bounding_boxes",
				service.NewFloatField("min_lat").Default(-90.0),
				service.NewFloatField("min_lon").Default(-180.0),
				service.NewFloatField("max_lat").Default(90.0),
				service.NewFloatField("max_lon").Default(180.0),
			).Description("List of bounding boxes to track. A bounding box is defined by its minimum and maximum latitude and longitude."),
			service.NewStringListField("filter_message_types").Default([]string{}).Description("Optional: List of AIS message types to filter"),
			service.NewStringListField("filters_ship_mmsi").Default([]string{}).Description("Optional: List of Ship MMSI strings to filter"),
		)
}

func init() {
	err := service.RegisterInput("aisstream", aisstreamInputSpec(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			return newAisstreamInput(conf)
		})
	if err != nil {
		panic(err)
	}
}

// ------------------------------------------------------------------------------------

type aisstreamInput struct {
	apiKey             string
	url                string
	boundingBoxes      [][][]float64
	filterMessageTypes []aisstream.AisMessageTypes
	filtersShipMMSI    []string

	conn *websocket.Conn
	mu   sync.Mutex
}

func newAisstreamInput(conf *service.ParsedConfig) (service.Input, error) {
	apiKey, err := conf.FieldString("api_key")
	if err != nil {
		return nil, err
	}

	url, err := conf.FieldString("url")
	if err != nil {
		return nil, err
	}

	boxesList, err := conf.FieldObjectList("bounding_boxes")
	if err != nil {
		return nil, err
	}

	var boundingBoxes [][][]float64
	for _, box := range boxesList {
		minLat, _ := box.FieldFloat("min_lat")
		minLon, _ := box.FieldFloat("min_lon")
		maxLat, _ := box.FieldFloat("max_lat")
		maxLon, _ := box.FieldFloat("max_lon")
		// Convert the configuration objects to the [][][]float64 expected by aisStream
		boundingBoxes = append(boundingBoxes, [][]float64{{minLat, minLon}, {maxLat, maxLon}})
	}

	filterMsgTypesStr, err := conf.FieldStringList("filter_message_types")
	if err != nil {
		return nil, err
	}

	var filterMessageTypes []aisstream.AisMessageTypes
	for _, m := range filterMsgTypesStr {
		filterMessageTypes = append(filterMessageTypes, aisstream.AisMessageTypes(m))
	}

	filtersShipMMSI, err := conf.FieldStringList("filters_ship_mmsi")
	if err != nil {
		return nil, err
	}

	input := &aisstreamInput{
		apiKey:             apiKey,
		url:                url,
		boundingBoxes:      boundingBoxes,
		filterMessageTypes: filterMessageTypes,
		filtersShipMMSI:    filtersShipMMSI,
	}

	// AutoRetryNacks buffers unacknowledged messages locally to handle processing errors
	// since we cannot easily "rewind" a live WebSocket stream.
	return service.AutoRetryNacks(input), nil
}

func (a *aisstreamInput) Connect(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Already connected
	if a.conn != nil {
		return nil
	}

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, a.url, nil)
	if err != nil {
		return err
	}

	// Craft the subscription object
	subMsg := aisstream.SubscriptionMessage{
		APIKey:             a.apiKey,
		BoundingBoxes:      a.boundingBoxes,
		FiltersShipMMSI:    a.filtersShipMMSI,
		FilterMessageTypes: a.filterMessageTypes,
	}

	subMsgBytes, err := json.Marshal(subMsg)
	if err != nil {
		conn.Close()
		return err
	}

	// Send the subscription payload
	if err := conn.WriteMessage(websocket.TextMessage, subMsgBytes); err != nil {
		conn.Close()
		return err
	}

	a.conn = conn
	return nil
}

func (a *aisstreamInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	a.mu.Lock()
	conn := a.conn
	a.mu.Unlock()

	if conn == nil {
		return nil, nil, service.ErrNotConnected
	}

	// Block and read the next message from the WebSocket stream
	_, p, err := conn.ReadMessage()
	if err != nil {
		// Connection lost or closed, wipe it so Connect() gets called again by Bento
		a.mu.Lock()
		if a.conn == conn {
			a.conn.Close()
			a.conn = nil
		}
		a.mu.Unlock()
		return nil, nil, service.ErrNotConnected
	}

	// Since WebSocket data comes through as JSON naturally, we can pass it directly
	// into a new Bento message payload.
	msg := service.NewMessage(p)

	// Create an empty acknowledgment func (fire-and-forget logic over Websocket)
	ackFunc := func(context.Context, error) error { return nil }

	return msg, ackFunc, nil
}

func (a *aisstreamInput) Close(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.conn != nil {
		err := a.conn.Close()
		a.conn = nil
		return err
	}
	return nil
}
