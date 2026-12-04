package model

// ServiceRef names one port of a tenant-scoped service.
type ServiceRef struct {
	Service string `json:"service"`
	Port    string `json:"port"`
}

func (r ServiceRef) Valid() bool { return ExactName(r.Service) && ExactName(r.Port) }
