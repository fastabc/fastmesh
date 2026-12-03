package store

import (
	"context"
	"errors"
	"time"
)

var ErrViewUnsupported = errors.New("store: coherent view unsupported")

// Range selects a tenant and kind. An empty field selects all values.
type Range struct{ Tenant, Kind string }

// Matches reports whether k falls within the range.
func (r Range) Matches(k ObjectKey) bool {
	return (r.Tenant == "" || r.Tenant == k.Tenant) &&
		(r.Kind == "" || r.Kind == k.Kind)
}

// View owns copies of objects read at one backend revision. Revision orders
// views across controller restarts sharing the same persistent backend.
type View struct {
	Revision int64
	Objects  map[Range][]Object
}

type Viewer interface {
	View(context.Context, []Range) (View, error)
}

func (s *MeteredStore) View(ctx context.Context, ranges []Range) (View, error) {
	started := time.Now()
	viewer, ok := s.next.(Viewer)
	if !ok {
		s.observe(opView, started, ErrViewUnsupported)
		return View{}, ErrViewUnsupported
	}
	v, err := viewer.View(ctx, ranges)
	s.observe(opView, started, err)
	return v, err
}

func (s fencedStore) View(ctx context.Context, ranges []Range) (View, error) {
	viewer, ok := s.inner.(Viewer)
	if !ok {
		return View{}, ErrViewUnsupported
	}
	return viewer.View(ctx, ranges)
}
