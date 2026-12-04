package onboarding

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

const (
	KindRegistrationToken   = "RegistrationToken"
	KindEnrollmentToken     = "EnrollmentToken"
	registrationTokenPrefix = "fmreg"
	enrollmentTokenPrefix   = "fmenroll"
)

func tokenKindAndPrefix(managed bool) (kind, prefix string) {
	if managed {
		return KindEnrollmentToken, enrollmentTokenPrefix
	}
	return KindRegistrationToken, registrationTokenPrefix
}

var (
	ErrInvalidToken   = errors.New("onboarding: invalid token")
	ErrRevokedToken   = errors.New("onboarding: revoked token")
	ErrExhaustedToken = errors.New("onboarding: exhausted token")
	ErrExpiredToken   = errors.New("onboarding: expired token")
)

// Manager persists token metadata and validates presented tokens.
type Manager struct {
	objects       store.ObjectStore
	rand          io.Reader
	clock         func() time.Time
	PruneInterval time.Duration
	pruneMu       sync.Mutex
	nextPrune     time.Time
}

// Option customizes Manager.
type Option func(*Manager)

// WithClock sets the time source.
func WithClock(clock func() time.Time) Option {
	return func(m *Manager) {
		if clock != nil {
			m.clock = clock
		}
	}
}

// WithPruneInterval sets the minimum interval between full PruneExpired scans.
func WithPruneInterval(interval time.Duration) Option {
	return func(m *Manager) {
		if interval > 0 {
			m.PruneInterval = interval
		}
	}
}

func (m *Manager) pruneInterval() time.Duration {
	if m.PruneInterval > 0 {
		return m.PruneInterval
	}
	return time.Minute
}

func (m *Manager) notePossibleExpiry(at time.Time) {
	if at.IsZero() {
		return
	}
	m.pruneMu.Lock()
	if !m.nextPrune.IsZero() && at.Before(m.nextPrune) {
		m.nextPrune = at
	}
	m.pruneMu.Unlock()
}

// New returns a token manager.
func New(objects store.ObjectStore, opts ...Option) *Manager {
	m := &Manager{
		objects: objects,
		rand:    rand.Reader,
		clock:   func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Token is token metadata. Secret material is never stored here.
type Token struct {
	MaxUses     uint64            `json:"max_uses,omitempty"`
	Uses        uint64            `json:"uses,omitempty"`
	Ephemeral   bool              `json:"ephemeral,omitempty"`
	ID          string            `json:"id"`
	Tenant      string            `json:"tenant"`
	Description string            `json:"description,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
	ExpiresAt   time.Time         `json:"expires_at,omitempty"`
	RevokedAt   time.Time         `json:"revoked_at,omitempty"`
}

type storedToken struct {
	Token
	SecretHash string           `json:"secret_hash"`
	Managed    *EnrollmentIdentity `json:"managed,omitempty"`
}

// RegistrationTokenRequest describes one registration token creation.
type RegistrationTokenRequest struct {
	Tenant      string
	Description string
	Labels      map[string]string
	TTL         time.Duration
	MaxUses     uint64
	Ephemeral   bool
}

// IssuedToken returns token metadata and the one-time raw token.
type IssuedToken struct {
	Token Token
	Raw   string
}

// CreateRegistration creates and stores a new registration token (fmreg.*).
func (m *Manager) CreateRegistration(ctx context.Context, req RegistrationTokenRequest) (IssuedToken, error) {
	return m.create(ctx, req, nil)
}

func (m *Manager) create(ctx context.Context, req RegistrationTokenRequest, managed *EnrollmentIdentity) (IssuedToken, error) {
	now := m.clock().UTC()
	id, err := randomPart(m.rand, 16)
	if err != nil {
		return IssuedToken{}, err
	}
	secret, err := randomPart(m.rand, 32)
	if err != nil {
		return IssuedToken{}, err
	}
	t := Token{
		ID:      id,
		MaxUses: req.MaxUses, Ephemeral: req.Ephemeral,
		Tenant:      req.Tenant,
		Description: req.Description,
		Labels:      maps.Clone(req.Labels),
		CreatedAt:   now,
	}
	if t.Tenant == "" {
		t.Tenant = model.DefaultTenant
	}
	if req.TTL > 0 {
		t.ExpiresAt = now.Add(req.TTL)
	}
	kind, prefix := tokenKindAndPrefix(managed != nil)
	secretInput := secret
	if managed != nil {
		secretInput = enrollmentTokenPrefix + "." + secret
	}
	stored := storedToken{Token: t, SecretHash: hashSecret(secretInput), Managed: managed}
	data, err := json.Marshal(stored)
	if err != nil {
		return IssuedToken{}, err
	}
	if _, err := m.objects.PutObject(ctx, store.Object{
		Key: store.ObjectKey{
			Tenant: model.SystemTenant,
			Kind:   kind,
			Name:   id,
		},
		Data: data,
	}); err != nil {
		return IssuedToken{}, err
	}
	m.notePossibleExpiry(t.ExpiresAt)
	return IssuedToken{Token: t, Raw: prefix + "." + id + "." + secret}, nil
}

// Get returns token metadata by ID.
func (m *Manager) Get(ctx context.Context, id string) (Token, error) {
	stored, err := m.getStored(ctx, id)
	if err != nil {
		return Token{}, err
	}
	return stored.Token, nil
}

// List returns all token metadata sorted by creation time then ID.
func (m *Manager) List(ctx context.Context) ([]Token, error) {
	regObjs, err := m.objects.ListObjects(ctx, model.SystemTenant, KindRegistrationToken)
	if err != nil {
		return nil, err
	}
	enrollObjs, err := m.objects.ListObjects(ctx, model.SystemTenant, KindEnrollmentToken)
	if err != nil {
		return nil, err
	}
	out := make([]Token, 0, len(regObjs)+len(enrollObjs))
	for _, obj := range append(regObjs, enrollObjs...) {
		stored, err := decodeStored(obj.Data)
		if err != nil {
			return nil, err
		}
		out = append(out, stored.Token)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// RevokeRegistration revokes an existing registration token by ID.
func (m *Manager) RevokeRegistration(ctx context.Context, id string) error {
	return m.revoke(ctx, id, false)
}

// RevokeEnrollment revokes the token only if it was issued for managed enrollment.
func (m *Manager) RevokeEnrollment(ctx context.Context, id string) error {
	return m.revoke(ctx, id, true)
}

func (m *Manager) revoke(ctx context.Context, id string, managedOnly bool) error {
	kind, _ := tokenKindAndPrefix(managedOnly)
	unchanged := errors.New("token already revoked")
	_, err := store.UpdateJSON(ctx, m.objects, store.ObjectKey{Tenant: model.SystemTenant, Kind: kind, Name: id}, 32, func(stored *storedToken, exists bool) error {
		if !exists || (managedOnly && stored.Managed == nil) {
			return store.ErrNotFound
		}
		if !stored.RevokedAt.IsZero() {
			return unchanged
		}
		stored.RevokedAt = m.clock().UTC()
		return nil
	})
	if errors.Is(err, unchanged) {
		return nil
	}
	return err
}

func (m *Manager) getStored(ctx context.Context, id string) (storedToken, error) {
	obj, err := m.objects.GetObject(ctx, store.ObjectKey{
		Tenant: model.SystemTenant,
		Kind:   KindRegistrationToken,
		Name:   id,
	})
	if errors.Is(err, store.ErrNotFound) {
		obj, err = m.objects.GetObject(ctx, store.ObjectKey{
			Tenant: model.SystemTenant,
			Kind:   KindEnrollmentToken,
			Name:   id,
		})
	}
	if err != nil {
		return storedToken{}, err
	}
	return decodeStored(obj.Data)
}

func decodeStored(data []byte) (storedToken, error) {
	var stored storedToken
	if err := json.Unmarshal(data, &stored); err != nil {
		return storedToken{}, err
	}
	return stored, nil
}

func parseRawWithPrefix(raw, prefix string) (id, secret string, err error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] != prefix || parts[1] == "" || parts[2] == "" {
		return "", "", ErrInvalidToken
	}
	return parts[1], parts[2], nil
}

func randomPart(r io.Reader, n int) (string, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func hashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// Exhaustion prevents new registrations, but not retrieval of a committed result.
func (m *Manager) validate(stored storedToken, secret string, checkUses bool) error {
	if subtle.ConstantTimeCompare([]byte(stored.SecretHash), []byte(hashSecret(secret))) != 1 {
		return ErrInvalidToken
	}
	if !stored.RevokedAt.IsZero() {
		return ErrRevokedToken
	}
	if !stored.ExpiresAt.IsZero() && !m.clock().Before(stored.ExpiresAt) {
		return ErrExpiredToken
	}
	if checkUses && stored.MaxUses > 0 && stored.Uses >= stored.MaxUses {
		return ErrExhaustedToken
	}
	return nil
}
