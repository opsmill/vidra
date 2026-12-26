// internal/domain/infrahub.go
package domain

import (
	"context"
	"errors"
	"io"
)

var (
	// ErrTokenRefused means that Infrahub does not accept the token any more, for example because it expired.
	ErrTokenRefused = errors.New("infrahub refused the token")
	// ErrUnreachable means that Infrahub gave no answer.
	ErrUnreachable = errors.New("infrahub did not answer")
)

// InfrahubClient defines methods for interacting with Infrahub.
type InfrahubClient interface {
	Login(apiURL, username, password string) (string, error)
	RunQuery(queryName string, apiURL string, artifactName string, targetBranche string, targetDate string, token string) (*[]Artifact, error)
	// BuildURL(apiURL, path string, queryParams, headers map[string]string) (string, error)
	DownloadArtifact(apiURL string, artifactID string, targetBranche string, targetDate string, token string) (io.Reader, error)
	// ReadNodes reads nodes of one kind by their human friendly IDs, with one request.
	// It returns a node for each ID. A node that does not exist has an empty ID.
	ReadNodes(ctx context.Context, session Session, kind string, attributes []string, humanFriendlyIDs [][]string) ([]Node, error)
	// UpdateNodes updates nodes of one kind, with one request. It returns an error for each update that Infrahub refused.
	UpdateNodes(ctx context.Context, session Session, kind string, updates []NodeUpdate) ([]error, error)
}
