package cloudevents

import (
	"encoding/json"
	"fmt"

	ce "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/order-management/internal/application/errdesc"
)

// DataAs is e.DataAs with a value-free error. The SDK's error quotes the whole
// payload, so it is neither returned nor wrapped: the data is decoded again
// only to name what is wrong.
func DataAs(e ce.Event, dst any) error {
	if e.DataAs(dst) == nil {
		return nil
	}
	if err := json.Unmarshal(e.Data(), dst); err != nil {
		return fmt.Errorf("cloudevents: %s", errdesc.JSON(err))
	}
	return fmt.Errorf("cloudevents: data does not match its content type")
}
