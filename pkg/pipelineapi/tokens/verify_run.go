package tokens

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const runTokenClockSkew = 60 * time.Second

// VerifyRunToken checks a run token presented to pipeline-api itself and
// returns the run (or preview) it was minted for. The checks are those of the
// gateway's runtoken validator that do not depend on its environment: RS256
// signature and kid of signer, exp and nbf, issuer, the catalog audience,
// token_kind=run, and sub == run_id. The project and warehouse claims are not
// returned: the caller reads them from the run's row.
func VerifyRunToken(signer *Signer, raw string) (uuid.UUID, error) {
	claims := jwt.MapClaims{}
	if _, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if kid, _ := t.Header["kid"].(string); kid != signer.KeyID {
			return nil, errors.New("unknown kid")
		}
		return signer.Public(), nil
	},
		jwt.WithValidMethods([]string{"RS256"}),
		jwt.WithLeeway(runTokenClockSkew),
		jwt.WithExpirationRequired(),
		jwt.WithIssuer(tokenIssuer),
		jwt.WithAudience(TableTokenAudience),
	); err != nil {
		return uuid.Nil, fmt.Errorf("verify run token: %w", err)
	}
	if kind, _ := claims["token_kind"].(string); kind != TokenKindRun {
		return uuid.Nil, errors.New("verify run token: not a run token")
	}
	runID, _ := claims["run_id"].(string)
	if sub, _ := claims["sub"].(string); sub != runID {
		return uuid.Nil, errors.New("verify run token: sub is not the run")
	}
	id, err := uuid.Parse(runID)
	if err != nil {
		return uuid.Nil, errors.New("verify run token: run_id is not a UUID")
	}
	return id, nil
}
