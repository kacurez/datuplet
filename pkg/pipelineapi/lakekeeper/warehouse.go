package lakekeeper

import "encoding/json"

// Warehouse is one lakekeeper warehouse: the catalog addresses it by Name,
// FGA objects by ID.
type Warehouse struct {
	Name string
	ID   string
}

// UnmarshalJSON decodes a management-API list entry, preferring
// "warehouse-id" over "id".
func (w *Warehouse) UnmarshalJSON(b []byte) error {
	var raw struct {
		Name        string `json:"name"`
		ID          string `json:"id"`
		WarehouseID string `json:"warehouse-id"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	w.Name, w.ID = raw.Name, raw.WarehouseID
	if w.ID == "" {
		w.ID = raw.ID
	}
	return nil
}
