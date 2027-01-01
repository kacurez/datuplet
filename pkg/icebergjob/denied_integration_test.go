//go:build integration

package icebergjob

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// TestIntegrationDeniedObject asks RustFS for objects with session credentials of
// different policies. With Lakekeeper's, which allow a listing only under the
// table's prefix, a missing object gets a 403, as AWS documents for S3 without
// s3:ListBucket; with a listing of the whole bucket allowed, it gets a 404.
func TestIntegrationDeniedObject(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	const (
		name, bucket = "ij-it-denied", "denied"
		user, secret = "ij-it-root", "ij-it-secret-pw"
		image        = "docker.io/rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
	)
	remove := func() { _ = exec.Command("docker", "rm", "-f", "-v", name).Run() }
	remove()
	t.Cleanup(remove)
	addr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
	runDetached(t, name, []string{"RUSTFS_ACCESS_KEY=" + user, "RUSTFS_SECRET_KEY=" + secret, "RUSTFS_REGION=local-01",
		"RUSTFS_ADDRESS=" + addr, "RUSTFS_CONSOLE_ENABLE=false"}, image)
	endpoint := "http://" + addr
	waitHTTP(ctx, t, endpoint+"/health/ready")
	root, err := minio.New(addr, &minio.Options{Creds: credentials.NewStaticV4(user, secret, ""), Region: "local-01"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "local-01"}); err != nil {
		t.Fatal(err)
	}
	// "gone" is a prefix of the name of another object.
	for _, key := range []string{"t/there", "t/gone.tmp"} {
		if _, err := root.PutObject(ctx, bucket, key, strings.NewReader("x"), 1, minio.PutObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	const (
		objects   = `{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::denied/t/*"}`
		listTable = `{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::denied","Condition":{"StringLike":{"s3:prefix":"t/*"}}}`
		listAll   = `{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::denied"}`
	)
	for _, tc := range []struct {
		name      string
		statement []string
		object    string
		denied    bool // the answer is a 403, not a 404
		gone      bool
	}{
		{"missing, as Lakekeeper vends", []string{objects, listTable}, "gone", true, true},
		{"missing, the bucket can be listed", []string{objects, listAll}, "gone", false, true},
		{"missing, no listing", []string{objects}, "gone", true, false},
		{"there, not readable", []string{listTable}, "there", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sts, err := credentials.NewSTSAssumeRole(endpoint, credentials.STSAssumeRoleOptions{
				AccessKey: user, SecretKey: secret, Location: "local-01", DurationSeconds: 3600,
				Policy: `{"Version":"2012-10-17","Statement":[` + strings.Join(tc.statement, ",") + `]}`,
			})
			if err != nil {
				t.Fatal(err)
			}
			c, err := sts.GetWithContext(nil)
			if err != nil {
				t.Fatal(err)
			}
			path := "s3://" + bucket + "/t/" + tc.object
			fsys, err := iceio.LoadFS(ctx, map[string]string{
				iceio.S3EndpointURL: endpoint, iceio.S3Region: "local-01", iceio.S3ForceVirtualAddressing: "false",
				iceio.S3AccessKeyID: c.AccessKeyID, iceio.S3SecretAccessKey: c.SecretAccessKey, iceio.S3SessionToken: c.SessionToken,
			}, path)
			if err != nil {
				t.Fatal(err)
			}
			_, openErr := fsys.Open(path)
			for op, err := range map[string]error{"open": openErr, "remove": fsys.Remove(path)} {
				if isDeniedErr(err) != tc.denied || isNotFoundErr(err) == tc.denied {
					t.Errorf("%s: the answer is %v, want denied = %v", op, err, tc.denied)
				}
				if got := isGone(ctx, fsys, path, err); got != tc.gone {
					t.Errorf("%s: isGone(%v) = %v, want %v", op, err, got, tc.gone)
				}
			}
		})
	}
}
