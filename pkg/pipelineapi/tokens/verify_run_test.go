package tokens_test

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

func TestVerifyRunToken(t *testing.T) {
	signer := sharedSigner(t)
	run := uuid.New()
	raw, err := tokens.MintRunToken(userCtx(t, uuid.New()), signer, tokens.RunSpec{RunID: run.String(), Lifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := tokens.VerifyRunToken(signer, raw); err != nil || got != run {
		t.Fatalf("got %s, %v, want %s", got, err, run)
	}
	if _, err := tokens.VerifyRunToken(sharedSigner(t), raw); err == nil {
		t.Error("a token of another key was accepted")
	}

	now := time.Now()
	for name, change := range map[string]func(jwt.MapClaims){
		"expired":        func(c jwt.MapClaims) { c["exp"] = now.Add(-2 * time.Minute).Unix() },
		"no expiry":      func(c jwt.MapClaims) { delete(c, "exp") },
		"not yet valid":  func(c jwt.MapClaims) { c["nbf"] = now.Add(5 * time.Minute).Unix() },
		"other issuer":   func(c jwt.MapClaims) { c["iss"] = "x" },
		"other audience": func(c jwt.MapClaims) { c["aud"] = tokens.APITokenAudience },
		"other kind":     func(c jwt.MapClaims) { c["token_kind"] = tokens.TokenKindImpersonation },
		"no kind":        func(c jwt.MapClaims) { delete(c, "token_kind") },
		"other subject":  func(c jwt.MapClaims) { c["sub"] = uuid.NewString() },
		"no run":         func(c jwt.MapClaims) { delete(c, "sub"); delete(c, "run_id") },
	} {
		claims := jwt.MapClaims{
			"iss": "datuplet-api", "aud": tokens.TableTokenAudience, "token_kind": tokens.TokenKindRun,
			"sub": run.String(), "run_id": run.String(), "exp": now.Add(time.Hour).Unix(),
		}
		change(claims)
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		tok.Header["kid"] = signer.KeyID
		raw, err := tok.SignedString(signer.Private())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tokens.VerifyRunToken(signer, raw); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	hmac := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": "datuplet-api", "aud": tokens.TableTokenAudience, "token_kind": tokens.TokenKindRun,
		"sub": run.String(), "run_id": run.String(), "exp": now.Add(time.Hour).Unix(),
	})
	hmac.Header["kid"] = signer.KeyID
	raw, _ = hmac.SignedString([]byte("k"))
	if _, err := tokens.VerifyRunToken(signer, raw); err == nil {
		t.Error("an HS256 token was accepted")
	}
}
