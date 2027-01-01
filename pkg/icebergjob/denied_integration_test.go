//go:build integration

package icebergjob

import (
	"context"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
	const name, bucket = "ij-it-denied", "denied"
	remove := func() { _ = exec.Command("docker", "rm", "-f", "-v", name).Run() }
	remove()
	t.Cleanup(remove)
	f := &fixture{storePort: freePort(t)}
	runDetached(t, name, storeEnv(f.storePort), storeImage)
	endpoint, root := f.storeEndpoint(), f.storeCore(t).Client
	waitHTTP(ctx, t, endpoint+"/health/ready")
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
		removed   bool // S3 deletes a missing object without an error
	}{
		{"missing, as Lakekeeper vends", []string{objects, listTable}, "gone", true, true, true},
		{"missing, the bucket can be listed", []string{objects, listAll}, "gone", false, true, true},
		{"missing, not deletable", []string{listTable}, "gone", true, true, true},
		// RustFS must name the prefix as it was asked for.
		{"missing, a name to encode", []string{objects, listTable}, "d=a b%20+&<é>/gone", true, true, true},
		{"missing, no listing", []string{objects}, "gone", true, false, true},
		{"there, not readable", []string{listTable}, "there", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sts, err := credentials.NewSTSAssumeRole(endpoint, credentials.STSAssumeRoleOptions{
				AccessKey: storeRootUser, SecretKey: storeRootPassword, Location: "local-01", DurationSeconds: 3600,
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
			if err := removeFile(ctx, fsys, path); (err == nil) != tc.removed {
				t.Errorf("removeFile = %v, want removed = %v", err, tc.removed)
			}
		})
	}

	// The pages of a listing repeat the token they were asked for with, as
	// isPageOf requires.
	t.Run("pages", func(t *testing.T) {
		fsys, err := iceio.LoadFS(ctx, map[string]string{
			iceio.S3EndpointURL: endpoint, iceio.S3Region: "local-01", iceio.S3ForceVirtualAddressing: "false",
			iceio.S3AccessKeyID: storeRootUser, iceio.S3SecretAccessKey: storeRootPassword,
		}, "s3://"+bucket+"/t")
		if err != nil {
			t.Fatal(err)
		}
		client, _, _, err := s3Object(ctx, fsys, "t/there")
		if err != nil {
			t.Fatal(err)
		}
		in := &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("t/"), MaxKeys: aws.Int32(1)}
		for i, key := range []string{"t/gone.tmp", "t/there"} {
			page, err := client.ListObjectsV2(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			quote := func(s *string) string {
				if s == nil {
					return "absent"
				}
				return strconv.Quote(*s)
			}
			t.Logf("page %d: ContinuationToken %s (asked for with %s), NextContinuationToken %s, IsTruncated %v, KeyCount %d, MaxKeys %d", i+1,
				quote(page.ContinuationToken), quote(in.ContinuationToken), quote(page.NextContinuationToken),
				aws.ToBool(page.IsTruncated), aws.ToInt32(page.KeyCount), aws.ToInt32(page.MaxKeys))
			if !isPageOf(page, bucket, "t/", aws.ToString(in.ContinuationToken)) || len(page.Contents) != 1 || aws.ToString(page.Contents[0].Key) != key {
				t.Errorf("page %d is not the one of %s: %+v", i+1, key, page)
			}
			if more := i == 0; aws.ToBool(page.IsTruncated) != more || (aws.ToString(page.NextContinuationToken) != "") != more {
				t.Errorf("page %d: more pages, want %v", i+1, more)
			}
			in.ContinuationToken = page.NextContinuationToken
		}
	})
}
