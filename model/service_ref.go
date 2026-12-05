package model

// ServiceRef names one port of a service. Empty Tenant defaults to the calling
// node's own tenant; non-empty Tenant targets a service exported from another tenant.
type ServiceRef struct {
	Tenant  string `json:"tenant,omitempty"`
	Service string `json:"service"`
	Port    string `json:"port"`
}

func (r ServiceRef) Valid() bool {
	return (r.Tenant == "" || ExactName(r.Tenant)) && ExactName(r.Service) && ExactName(r.Port)
}
