package storage

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"
	"github.com/peak/s5cmd/v2/log"
	url "github.com/peak/s5cmd/v2/storage/url"
	"io"
	"math"
	"math/big"
	"net/http"
	urlpkg "net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var sentinelURL = urlpkg.URL{}

const (
	// deleteObjectsMax is the max allowed objects to be deleted on single HTTP
	// request.
	deleteObjectsMax = 1000

	// Amazon Accelerated Transfer endpoint
	transferAccelEndpoint = "s3-accelerate.amazonaws.com"

	// Google Cloud Storage endpoint
	gcsEndpoint = "storage.googleapis.com"

	// the key of the object metadata which is used to handle retry decision on NoSuchUpload error
	metadataKeyRetryID = "s5cmd-upload-retry-id"
)

// Re-used AWS sessions dramatically improve performance.
var globalClientCache = &ClientCache{
	clients: map[Options]*s3.Client{},
	configs: map[Options]*aws.Config{},
}

// S3 is a storage type which interacts with S3API, DownloaderAPI and
// UploaderAPI.
type S3 struct {
	client                 *s3.Client
	presign                *s3.PresignClient
	config                 aws.Config
	downloader             downloader
	uploader               uploader
	endpointURL            urlpkg.URL
	dryRun                 bool
	useListObjectsV1       bool
	noSuchUploadRetryCount int
	requestPayer           types.RequestPayer
}
type s3Client interface {
	CopyObject(ctx context.Context, params *s3.CopyObjectInput, optFns ...func(*s3.Options)) (*s3.CopyObjectOutput, error)
	s3.HeadObjectAPIClient
	s3.ListObjectsV2APIClient
	ListObjectsAPIClient
	manager.UploadAPIClient
	manager.DownloadAPIClient
	manager.DeleteObjectsAPIClient
	manager.HeadBucketAPIClient
	CreateBucket(ctx context.Context, params *s3.CreateBucketInput, optFns ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
	ListBuckets(ctx context.Context, params *s3.ListBucketsInput, optFns ...func(*s3.Options)) (*s3.ListBucketsOutput, error)
	DeleteBucket(ctx context.Context, params *s3.DeleteBucketInput, optFns ...func(*s3.Options)) (*s3.DeleteBucketOutput, error)
	SelectObjectContent(ctx context.Context, params *s3.SelectObjectContentInput, optFns ...func(*s3.Options)) (*s3.SelectObjectContentOutput, error)
}

type downloader interface {
	Download(ctx context.Context, w io.WriterAt, input *s3.GetObjectInput, options ...func(*manager.Downloader)) (n int64, err error)
}

type uploader interface {
	Upload(ctx context.Context, input *s3.PutObjectInput, opts ...func(*manager.Uploader)) (*manager.UploadOutput, error)
}

func (s *S3) RequestPayer() types.RequestPayer {
	if s.requestPayer == "" {
		return ""
	}
	return s.requestPayer
}
func parseEndpoint(endpoint string) (urlpkg.URL, error) {
	if endpoint == "" {
		return sentinelURL, nil
	}
	// add a scheme to correctly parse the endpoint. Without a scheme,
	// url.Parse will put the host information in path"
	if !strings.HasPrefix(endpoint, "http") {
		endpoint = "http://" + endpoint
	}
	u, err := urlpkg.Parse(endpoint)
	if err != nil {
		return sentinelURL, fmt.Errorf("parse endpoint %q: %v", endpoint, err)
	}

	return *u, nil
}

// NewS3Storage creates new S3 client.
func newS3Storage(ctx context.Context, opts Options) (*S3, error) {
	endpointURL, err := parseEndpoint(opts.Endpoint)
	if err != nil {
		return nil, err
	}

	cfg, client, err := globalClientCache.newClient(ctx, opts)
	if err != nil {
		return nil, err
	}

	return &S3{
		client:                 client,
		presign:                s3.NewPresignClient(client),
		config:                 *cfg,
		downloader:             manager.NewDownloader(client),
		uploader:               manager.NewUploader(client),
		endpointURL:            endpointURL,
		requestPayer:           types.RequestPayer(opts.RequestPayer),
		noSuchUploadRetryCount: opts.NoSuchUploadRetryCount,
		useListObjectsV1:       opts.UseListObjectsV1,
		dryRun:                 opts.DryRun,
	}, nil
}

func (cc *ClientCache) newClient(ctx context.Context, opts Options) (*aws.Config, *s3.Client, error) {
	cc.Lock()
	defer cc.Unlock()

	if client, ok := cc.clients[opts]; ok {
		cfg := cc.configs[opts]
		return cfg, client, nil
	}
	var awsOpts []func(*config.LoadOptions) error

	if opts.NoSignRequest {
		// do not sign requests when making service API calls
		awsOpts = append(awsOpts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}

	if opts.CredentialFile != "" {
		awsOpts = append(awsOpts, config.WithSharedCredentialsFiles([]string{opts.CredentialFile}))
	}

	if opts.Profile != "" {
		awsOpts = append(awsOpts, config.WithSharedConfigProfile(opts.Profile))
	}

	loadCfg := os.Getenv("AWS_SDK_LOAD_CONFIG")
	// sdk does not check AWS_SDK_LOAD_CONFIG environment variable
	// check here explicitly for backwards compatibility
	// if AWS_SDK_LOAD_CONFIG is 0 (or a falsy value) disable shared configs

	if loadCfg != "" {
		if enable, _ := strconv.ParseBool(loadCfg); !enable {
			awsOpts = append(awsOpts, config.WithSharedConfigFiles([]string{}))
		}
	}
	endpointURL, err := parseEndpoint(opts.Endpoint)
	if err != nil {
		return &aws.Config{}, nil, err
	}

	useAccelerate := supportsTransferAcceleration(endpointURL)
	// AWS SDK handles transfer acceleration automatically. Setting the
	// Endpoint to a transfer acceleration endpoint would cause bucket
	// operations fail.
	if useAccelerate {
		endpointURL = sentinelURL
	}

	isVirtualHostStyle := isVirtualHostStyle(endpointURL)

	if endpointURL.String() != "" {
		endpoint := getEndpointOpts(endpointURL, isVirtualHostStyle)
		awsOpts = append(awsOpts, endpoint)
	}

	if opts.NoVerifySSL {
		httpClient := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.Proxy = http.ProxyFromEnvironment
			tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		})
		awsOpts = append(awsOpts, config.WithHTTPClient(httpClient))
	}

	if opts.LogLevel == log.LevelTrace {
		awsOpts = append(awsOpts, config.WithClientLogMode(aws.LogResponse|aws.LogRequest))
		awsOpts = append(awsOpts, config.WithLogger(SdkLogger{}))
	}
	awsOpts = append(awsOpts, config.WithRetryer(customRetryer(opts.MaxRetries)))

	awsOpts, err = getRegionOpts(ctx, opts, isVirtualHostStyle, awsOpts...)

	if err != nil {
		return &aws.Config{}, nil, err
	}

	cfg, err := config.LoadDefaultConfig(ctx, awsOpts...)

	if err != nil {
		return &aws.Config{}, nil, err
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = !isVirtualHostStyle
		o.UseAccelerate = useAccelerate
	})

	cc.clients[opts] = client
	cc.configs[opts] = &cfg

	return &cfg, client, nil
}

func (cc *ClientCache) clear() {
	cc.Lock()
	defer cc.Unlock()
	cc.clients = map[Options]*s3.Client{}
	cc.configs = map[Options]*aws.Config{}
}

func getEndpointOpts(endpointURL urlpkg.URL, isVirtualHostStyle bool) config.LoadOptionsFunc {

	endpoint := config.WithEndpointResolverWithOptions(aws.EndpointResolverWithOptionsFunc(
		func(service, region string, options ...interface{}) (aws.Endpoint, error) {
			return aws.Endpoint{
				URL:               endpointURL.String(),
				Source:            aws.EndpointSourceCustom,
				SigningRegion:     region,
				HostnameImmutable: !isVirtualHostStyle}, nil
		}))
	return endpoint
}

func getRegionOpts(ctx context.Context, opts Options, isVirtualHostStyle bool, awsOpts ...func(*config.LoadOptions) error) ([]func(*config.LoadOptions) error, error) {
	// Detects the region according to the following order of priority:
	// 1. --source-region or --destination-region flags of cp command.
	// 2. AWS_REGION environment variable.
	// 3. Region section of AWS profile.
	// 4. Auto-detection from bucket region (via HeadBucket).
	// 5. us-east-1 as default region.
	_, isEnvSet := os.LookupEnv("AWS_REGION")
	awsOpts = append(awsOpts, config.WithDefaultRegion("us-east-1"))

	if opts.region != "" {
		awsOpts = append(awsOpts, config.WithRegion(opts.region))
	} else if isEnvSet {
		//default config will load environment variable itself.
		return awsOpts, nil
	} else if opts.bucket == "" {
		return awsOpts, nil
	} else if opts.NoSignRequest {
		// GetBucketRegion uses HeadBucket with the active credential provider;
		// anonymous access cannot sign that call in aws-sdk-go-v2.
		return awsOpts, nil
	} else {
		tmpCfg, err := config.LoadDefaultConfig(ctx, awsOpts...)
		if err != nil {
			return nil, err
		}

		tmpClient := s3.NewFromConfig(tmpCfg, func(o *s3.Options) {
			o.UsePathStyle = !isVirtualHostStyle
		})

		// auto-detection
		region, err := manager.GetBucketRegion(ctx, tmpClient, opts.bucket, func(o *s3.Options) {
			o.Credentials = tmpCfg.Credentials
			o.UsePathStyle = !isVirtualHostStyle
		})
		if err != nil {

			if errHasCode(err, "bucket not found") {
				return awsOpts, err
			}
			// don't deny any request to the service if region auto-fetching
			// receives an error. Delegate error handling to command execution.
			err = fmt.Errorf("client: fetching region failed: %v", err)
			msg := log.ErrorMessage{Err: err.Error()}
			log.Error(msg)
		} else {
			awsOpts = append(awsOpts, config.WithRegion(region))
			return awsOpts, nil
		}
	}

	return awsOpts, nil
}

func customRetryer(maxRetries int) func() aws.Retryer {
	// AWS SDK counts maxAttempts instead of maxRetries.
	// Increase maxRetries by one to get maxAttempts.
	maxAttempts := maxRetries + 1

	return func() aws.Retryer {

		retrier := retry.AddWithMaxAttempts(retry.NewStandard(func(o *retry.StandardOptions) {
			o.MaxBackoff = 0 * time.Nanosecond
			o.RetryCost = 0
			o.RetryTimeoutCost = 0
			o.NoRetryIncrement = 0
		}), maxAttempts)
		retrier = retry.AddWithErrorCodes(retrier,
			"InternalError",
			"RequestError",
			"UseOfClosedNetworkConnection",
			"ConnectionResetByPeer",
			"RequestFailureRequestError",
			"RequestTimeout",
			"ResponseTimeout",
			"RequestTimeTooSkewed",
			"ProvisionedThroughputExceededException",
			"Throttling",
			"ThrottlingException",
			"RequestLimitExceeded",
			"RequestThrottled",
			"RequestThrottledException",
			"ConnectionReset",
			"ConnectionTimedOut",
			"BrokenPipe",
			"UnknownSDKError",
		)

		return retry.AddWithMaxBackoffDelay(retrier, time.Second*0)
	}
}

type SdkLogger struct{}

func (l SdkLogger) Logf(classification logging.Classification, format string, v ...interface{}) {
	_ = classification
	msg := log.TraceMessage{
		Message: fmt.Sprintf(format, v...),
	}
	log.Trace(msg)
}

// ClientCache holds client.Client according to s3Opts and it synchronizes
// access/modification.
type ClientCache struct {
	sync.Mutex
	clients map[Options]*s3.Client
	configs map[Options]*aws.Config
}

// Stat retrieves metadata from S3 object without returning the object itself.
func (s *S3) Stat(ctx context.Context, url *url.URL) (*Object, error) {

	output, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(url.Bucket),
		Key:          aws.String(url.Path),
		RequestPayer: s.RequestPayer(),
	})
	if err != nil {
		if errHasCode(err, "NotFound") {
			return nil, &ErrGivenObjectNotFound{ObjectAbsPath: url.Absolute()}
		}
		return nil, err
	}

	etag := aws.ToString(output.ETag)
	mod := aws.ToTime(output.LastModified)
	obj := &Object{
		URL:     url,
		Etag:    strings.Trim(etag, `"`),
		ModTime: &mod,
		Size:    aws.ToInt64(output.ContentLength),
	}
	if s.noSuchUploadRetryCount > 0 {
		if retryID, ok := output.Metadata[metadataKeyRetryID]; ok {
			obj.retryID = retryID
		}
	}

	return obj, nil
}

// List is a non-blocking S3 list operation which paginates and filters S3
// keys. If no object found or an error is encountered during this period,
// it sends these errors to object channel.
func (s *S3) List(ctx context.Context, url *url.URL, _ bool) <-chan *Object {
	if url.VersionID != "" || url.AllVersions {
		return s.listObjectVersions(ctx, url)
	}
	if s.useListObjectsV1 || IsGoogleEndpoint(s.endpointURL) {
		return s.listObjects(ctx, url)
	}

	return s.listObjectsV2(ctx, url)
}

func (s *S3) listObjectVersions(ctx context.Context, url *url.URL) <-chan *Object {
	listInput := &s3.ListObjectVersionsInput{
		Bucket:       aws.String(url.Bucket),
		Prefix:       aws.String(url.Prefix),
		RequestPayer: s.RequestPayer(),
	}
	if url.Delimiter != "" {
		listInput.Delimiter = aws.String(url.Delimiter)
	}

	objCh := make(chan *Object)
	go func() {
		defer close(objCh)
		objectFound := false
		var now time.Time

		paginator := s3.NewListObjectVersionsPaginator(s.client, listInput)
		for paginator.HasMorePages() {
			p, err := paginator.NextPage(ctx)
			if err != nil {
				objCh <- &Object{Err: err}
				return
			}
			for _, c := range p.CommonPrefixes {
				prefix := aws.ToString(c.Prefix)
				if !url.Match(prefix) {
					continue
				}
				newurl := url.Clone()
				newurl.Path = prefix
				objCh <- &Object{URL: newurl, Type: ObjectType{os.ModeDir}}
				objectFound = true
			}
			if now.IsZero() {
				now = time.Now().UTC()
			}
			for _, v := range p.Versions {
				key := aws.ToString(v.Key)
				if !url.Match(key) {
					continue
				}
				if url.VersionID != "" && url.VersionID != aws.ToString(v.VersionId) {
					continue
				}
				mod := aws.ToTime(v.LastModified).UTC()
				if mod.After(now) {
					objectFound = true
					continue
				}
				var objtype os.FileMode
				if strings.HasSuffix(key, "/") {
					objtype = os.ModeDir
				}
				newurl := url.Clone()
				newurl.Path = key
				newurl.VersionID = aws.ToString(v.VersionId)
				objCh <- &Object{
					URL:          newurl,
					Etag:         strings.Trim(aws.ToString(v.ETag), `"`),
					ModTime:      &mod,
					Type:         ObjectType{objtype},
					Size:         aws.ToInt64(v.Size),
					StorageClass: StorageClass(v.StorageClass),
				}
				objectFound = true
			}
			for _, d := range p.DeleteMarkers {
				key := aws.ToString(d.Key)
				if !url.Match(key) {
					continue
				}
				if url.VersionID != "" && url.VersionID != aws.ToString(d.VersionId) {
					continue
				}
				mod := aws.ToTime(d.LastModified).UTC()
				if mod.After(now) {
					objectFound = true
					continue
				}
				var objtype os.FileMode
				if strings.HasSuffix(key, "/") {
					objtype = os.ModeDir
				}
				newurl := url.Clone()
				newurl.Path = key
				newurl.VersionID = aws.ToString(d.VersionId)
				objCh <- &Object{
					URL:     newurl,
					ModTime: &mod,
					Type:    ObjectType{objtype},
					Size:    0,
				}
				objectFound = true
			}
		}
		if !objectFound && !url.IsBucket() {
			objCh <- &Object{Err: ErrNoObjectFound}
		}
	}()
	return objCh
}

func (s *S3) listObjectsV2(ctx context.Context, url *url.URL) <-chan *Object {
	listInput := s3.ListObjectsV2Input{
		Bucket:       aws.String(url.Bucket),
		Prefix:       aws.String(url.Prefix),
		RequestPayer: s.RequestPayer(),
	}

	if url.Delimiter != "" {
		listInput.Delimiter = &url.Delimiter
	}
	objCh := make(chan *Object)

	go func() {
		defer close(objCh)
		objectFound := false

		var now time.Time

		paginator := s3.NewListObjectsV2Paginator(s.client, &listInput)

		for paginator.HasMorePages() {
			p, err := paginator.NextPage(ctx)
			if err != nil {
				objCh <- &Object{Err: err}
				return
			}
			for _, c := range p.CommonPrefixes {
				prefix := aws.ToString(c.Prefix)
				if !url.Match(prefix) {
					continue
				}
				newurl := url.Clone()
				newurl.Path = prefix
				objCh <- &Object{
					URL:  newurl,
					Type: ObjectType{os.ModeDir},
				}

				objectFound = true
			}
			// track the instant object iteration began,
			// so it can be used to bypass objects created after this instant
			if now.IsZero() {
				now = time.Now().UTC()
			}

			for _, c := range p.Contents {
				key := aws.ToString(c.Key)
				if !url.Match(key) {
					continue
				}

				mod := aws.ToTime(c.LastModified).UTC()
				if mod.After(now) {
					objectFound = true
					continue
				}
				var objtype os.FileMode
				if strings.HasSuffix(key, "/") {
					objtype = os.ModeDir
				}

				newurl := url.Clone()
				newurl.Path = aws.ToString(c.Key)
				etag := aws.ToString(c.ETag)

				objCh <- &Object{
					URL:          newurl,
					Etag:         strings.Trim(etag, `"`),
					ModTime:      &mod,
					Type:         ObjectType{objtype},
					Size:         aws.ToInt64(c.Size),
					StorageClass: StorageClass(c.StorageClass),
				}

				objectFound = true
			}

		}

		if !objectFound && !url.IsBucket() {
			objCh <- &Object{Err: ErrNoObjectFound}
		}

	}()
	return objCh

}

// listObjects is used for cloud services that does not support S3
func (s *S3) listObjects(ctx context.Context, url *url.URL) <-chan *Object {
	listInput := s3.ListObjectsInput{
		Bucket:       aws.String(url.Bucket),
		Prefix:       aws.String(url.Prefix),
		RequestPayer: s.RequestPayer(),
	}

	if url.Delimiter != "" {
		listInput.Delimiter = &url.Delimiter
	}
	objCh := make(chan *Object)

	go func() {
		defer close(objCh)
		objectFound := false

		var now time.Time

		paginator := NewListObjectsPaginator(s.client, &listInput)
		for paginator.HasMorePages() {
			p, err := paginator.NextPage(ctx)
			if err != nil {
				objCh <- &Object{Err: err}
				return
			}
			for _, c := range p.CommonPrefixes {
				prefix := aws.ToString(c.Prefix)
				if !url.Match(prefix) {
					continue
				}

				newurl := url.Clone()
				newurl.Path = prefix
				objCh <- &Object{
					URL:  newurl,
					Type: ObjectType{os.ModeDir},
				}

				objectFound = true
			}
			// track the instant object iteration began,
			// so it can be used to bypass objects created after this instant
			if now.IsZero() {
				now = time.Now().UTC()
			}
			for _, c := range p.Contents {
				key := aws.ToString(c.Key)
				if !url.Match(key) {
					continue
				}

				mod := aws.ToTime(c.LastModified).UTC()
				if mod.After(now) {
					objectFound = true
					continue
				}

				var objtype os.FileMode
				if strings.HasSuffix(key, "/") {
					objtype = os.ModeDir
				}

				newurl := url.Clone()
				newurl.Path = aws.ToString(c.Key)
				etag := aws.ToString(c.ETag)

				objCh <- &Object{
					URL:          newurl,
					Etag:         strings.Trim(etag, `"`),
					ModTime:      &mod,
					Type:         ObjectType{objtype},
					Size:         aws.ToInt64(c.Size),
					StorageClass: StorageClass(c.StorageClass),
				}

				objectFound = true
			}

		}
		if !objectFound && !url.IsBucket() {
			objCh <- &Object{Err: ErrNoObjectFound}
		}

	}()
	return objCh
}

// ListObjectsAPIClient is a client that implements the ListObjectsV2 operation.
type ListObjectsAPIClient interface {
	ListObjects(ctx context.Context, params *s3.ListObjectsInput, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error)
}

var _ ListObjectsAPIClient = (*s3.Client)(nil)

// ListObjectsPaginatorOptions is the paginator options for ListObjects
type ListObjectsPaginatorOptions struct {
	// Sets the maximum number of keys returned in the response. By default the action
	// returns up to 1,000 key names. The response might contain fewer keys but will
	// never contain more.
	Limit int32

	// Set to true if pagination should stop if the service returns a pagination token
	// that matches the most recent token provided to the service.
	StopOnDuplicateToken bool
}

// ListObjectsPaginator is a paginator for ListObjects
type ListObjectsPaginator struct {
	options    ListObjectsPaginatorOptions
	client     ListObjectsAPIClient
	params     *s3.ListObjectsInput
	nextMarker *string
	firstPage  bool
}

// NewListObjectsPaginator returns a new ListObjectsPaginator
func NewListObjectsPaginator(client ListObjectsAPIClient, params *s3.ListObjectsInput, optFns ...func(*ListObjectsPaginatorOptions)) *ListObjectsPaginator {
	if params == nil {
		params = &s3.ListObjectsInput{}
	}

	options := ListObjectsPaginatorOptions{}
	if params.MaxKeys != nil && *params.MaxKeys != 0 {
		options.Limit = *params.MaxKeys
	}

	for _, fn := range optFns {
		fn(&options)
	}

	return &ListObjectsPaginator{
		options:    options,
		client:     client,
		params:     params,
		firstPage:  true,
		nextMarker: params.Marker,
	}
}

// HasMorePages returns a boolean indicating whether more pages are available
func (p *ListObjectsPaginator) HasMorePages() bool {
	return p.firstPage || (p.nextMarker != nil && len(*p.nextMarker) != 0)
}

// NextPage retrieves the next ListObjectsV2 page.
func (p *ListObjectsPaginator) NextPage(ctx context.Context, optFns ...func(*s3.Options)) (*s3.ListObjectsOutput, error) {
	if !p.HasMorePages() {
		return nil, fmt.Errorf("no more pages available")
	}

	params := *p.params
	params.Marker = p.nextMarker

	if p.options.Limit != 0 {
		params.MaxKeys = aws.Int32(p.options.Limit)
	}

	result, err := p.client.ListObjects(ctx, &params, optFns...)
	if err != nil {
		return nil, err
	}
	p.firstPage = false

	prevToken := p.nextMarker
	p.nextMarker = nil
	if aws.ToBool(result.IsTruncated) {
		p.nextMarker = result.NextMarker
	}

	if p.options.StopOnDuplicateToken &&
		prevToken != nil &&
		p.nextMarker != nil &&
		*prevToken == *p.nextMarker {
		p.nextMarker = nil
	}

	return result, nil
}

func (s *S3) Copy(ctx context.Context, from, to *url.URL, metadata Metadata) error {
	if s.dryRun {
		return nil
	}
	// SDK expects CopySource like "bucket[/key]
	copySource := from.EscapedPath()

	input := s3.CopyObjectInput{
		Bucket:     aws.String(to.Bucket),
		Key:        aws.String(to.Path),
		CopySource: aws.String(copySource),
	}

	storageClass := metadata.StorageClass
	if storageClass != "" {
		input.StorageClass = types.StorageClass(storageClass)
	}

	sseEncryption := metadata.EncryptionMethod
	if sseEncryption != "" {
		input.ServerSideEncryption = types.ServerSideEncryption(sseEncryption)
		sseKmsKeyID := metadata.EncryptionKeyID
		if sseKmsKeyID != "" {
			input.SSEKMSKeyId = aws.String(sseKmsKeyID)
		}
	}

	acl := metadata.ACL
	if acl != "" {
		input.ACL = types.ObjectCannedACL(acl)
	}

	cacheControl := metadata.CacheControl
	if cacheControl != "" {
		input.CacheControl = aws.String(cacheControl)
	}

	expires := metadata.Expires
	if expires != "" {
		t, err := time.Parse(time.RFC3339, expires)
		if err != nil {
			return err
		}
		input.Expires = aws.Time(t)
	}
	_, err := s.client.CopyObject(ctx, &input)

	return err
}

// Read fetches the remote object and returns its contents as an io.ReadCloser.
func (s *S3) Read(ctx context.Context, src *url.URL) (io.ReadCloser, error) {
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:       aws.String(src.Bucket),
		Key:          aws.String(src.Path),
		RequestPayer: s.RequestPayer(),
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// Get is a multipart download operation which downloads S3 objects into any
// destination that implements io.WriterAt interface.
// Makes a single 'GetObject' call if 'concurrency' is 1 and ignores 'partSize'.
func (s *S3) Get(
	ctx context.Context,
	from *url.URL,
	to io.WriterAt,
	concurrency int,
	partSize int64,
) (int64, error) {
	if s.dryRun {
		return 0, nil
	}

	return s.downloader.Download(ctx, to, &s3.GetObjectInput{
		Bucket:       aws.String(from.Bucket),
		Key:          aws.String(from.Path),
		RequestPayer: s.RequestPayer(),
	}, func(u *manager.Downloader) {
		u.PartSize = partSize
		u.Concurrency = concurrency
	})
}

type SelectQuery struct {
	InputFormat           string
	InputContentStructure string
	FileHeaderInfo        string
	OutputFormat          string
	ExpressionType        string
	Expression            string
	CompressionType       string
}

type eventType string

const (
	jsonType    eventType = "json"
	csvType     eventType = "csv"
	parquetType eventType = "parquet"
)

func parseInputSerialization(e eventType, c string, delimiter string, headerInfo string) (*types.InputSerialization, error) {
	var s *types.InputSerialization
	switch e {
	case jsonType:
		s = &types.InputSerialization{
			JSON: &types.JSONInput{Type: types.JSONType(delimiter)},
		}
		if c != "" {
			s.CompressionType = types.CompressionType(c)
		}
	case csvType:
		s = &types.InputSerialization{
			CSV: &types.CSVInput{
				FieldDelimiter: aws.String(delimiter),
				FileHeaderInfo: types.FileHeaderInfo(headerInfo),
			},
		}
		if c != "" {
			s.CompressionType = types.CompressionType(c)
		}
	case parquetType:
		s = &types.InputSerialization{Parquet: &types.ParquetInput{}}
	default:
		return nil, fmt.Errorf("input format is not valid")
	}
	return s, nil
}

func parseOutputSerialization(e eventType, delimiter string, reader io.Reader) (*types.OutputSerialization, EventStreamDecoder, error) {
	var s *types.OutputSerialization
	var decoder EventStreamDecoder
	switch e {
	case jsonType:
		s = &types.OutputSerialization{JSON: &types.JSONOutput{}}
		decoder = NewJSONDecoder(reader)
	case csvType:
		s = &types.OutputSerialization{
			CSV: &types.CSVOutput{FieldDelimiter: aws.String(delimiter)},
		}
		decoder = NewCsvDecoder(reader)
	default:
		return nil, nil, fmt.Errorf("output serialization is not valid")
	}
	return s, decoder, nil
}

func (s *S3) Select(ctx context.Context, url *url.URL, query *SelectQuery, resultCh chan<- json.RawMessage) error {
	if s.dryRun {
		return nil
	}

	reader, writer := io.Pipe()
	inputFormat, err := parseInputSerialization(
		eventType(query.InputFormat),
		query.CompressionType,
		query.InputContentStructure,
		query.FileHeaderInfo,
	)
	if err != nil {
		return err
	}
	if query.InputFormat == string(jsonType) && query.OutputFormat == string(csvType) {
		query.InputContentStructure = ","
	}
	outputFormat, decoder, err := parseOutputSerialization(
		eventType(query.OutputFormat),
		query.InputContentStructure,
		reader,
	)
	if err != nil {
		return err
	}

	input := &s3.SelectObjectContentInput{
		Bucket:              aws.String(url.Bucket),
		Key:                 aws.String(url.Path),
		ExpressionType:      types.ExpressionType(query.ExpressionType),
		Expression:          aws.String(query.Expression),
		InputSerialization:  inputFormat,
		OutputSerialization: outputFormat,
	}

	resp, err := s.client.SelectObjectContent(ctx, input)
	if err != nil {
		return err
	}

	go func() {
		defer writer.Close()
		eventch := resp.GetStream().Reader.Events()
		defer resp.GetStream().Close()
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-eventch:
				if !ok {
					return
				}
				switch e := event.(type) {
				case *types.SelectObjectContentEventStreamMemberRecords:
					writer.Write(e.Value.Payload)
				}
			}
		}
	}()
	for {
		val, err := decoder.Decode()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		resultCh <- val
	}
	return resp.GetStream().Reader.Err()
}

// Put is a multipart upload operation to upload resources, which implements
// io.Reader interface, into S3 destination.
func (s *S3) Put(
	ctx context.Context,
	reader io.Reader,
	to *url.URL,
	metadata Metadata,
	concurrency int,
	partSize int64,
) error {
	if s.dryRun {
		return nil
	}

	contentType := metadata.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	input := &s3.PutObjectInput{
		Bucket:       aws.String(to.Bucket),
		Key:          aws.String(to.Path),
		Body:         reader,
		ContentType:  aws.String(contentType),
		Metadata:     make(map[string]string),
		RequestPayer: s.RequestPayer(),
	}

	storageClass := metadata.StorageClass
	if storageClass != "" {
		input.StorageClass = types.StorageClass(storageClass)
	}
	acl := metadata.ACL
	if acl != "" {
		input.ACL = types.ObjectCannedACL(acl)
	}

	cacheControl := metadata.CacheControl
	if cacheControl != "" {
		input.CacheControl = aws.String(cacheControl)
	}

	expires := metadata.Expires
	if expires != "" {
		t, err := time.Parse(time.RFC3339, expires)
		if err != nil {
			return err
		}
		input.Expires = aws.Time(t)
	}

	sseEncryption := metadata.EncryptionMethod
	if sseEncryption != "" {
		input.ServerSideEncryption = types.ServerSideEncryption(sseEncryption)
		sseKmsKeyID := metadata.EncryptionKeyID
		if sseKmsKeyID != "" {
			input.SSEKMSKeyId = aws.String(sseKmsKeyID)
		}
	}

	contentEncoding := metadata.ContentEncoding
	if contentEncoding != "" {
		input.ContentEncoding = aws.String(contentEncoding)
	}
	// add retry ID to the object metadata
	if s.noSuchUploadRetryCount > 0 {
		input.Metadata[metadataKeyRetryID] = generateRetryID()
	}

	uploaderOptsFn := func(u *manager.Uploader) {
		u.PartSize = partSize
		u.Concurrency = concurrency
	}
	_, err := s.uploader.Upload(ctx, input, uploaderOptsFn)

	if errHasCode(err, "NoSuchUpload") && s.noSuchUploadRetryCount > 0 {
		return s.retryOnNoSuchUpload(ctx, to, input, err, uploaderOptsFn)
	}

	return err
}

func (s *S3) retryOnNoSuchUpload(ctx context.Context, to *url.URL, input *s3.PutObjectInput,
	err error, uploaderOpts ...func(*manager.Uploader)) error {

	var expectedRetryID string
	if ID, ok := input.Metadata[metadataKeyRetryID]; ok {
		expectedRetryID = ID
	}

	attempts := 0
	for ; errHasCode(err, "NoSuchUpload") && attempts < s.noSuchUploadRetryCount; attempts++ {
		// check if object exists and has the retry ID we provided, if it does
		// then it means that one of previous uploads was succesfull despite the received error.
		obj, sErr := s.Stat(ctx, to)
		if sErr == nil && obj.retryID == expectedRetryID {
			err = nil
			break
		}

		msg := log.DebugMessage{Err: fmt.Sprintf("Retrying to upload %v upon error: %q", to, err.Error())}
		log.Debug(msg)

		_, err = s.uploader.Upload(ctx, input, uploaderOpts...)
	}

	if errHasCode(err, "NoSuchUpload") && s.noSuchUploadRetryCount > 0 {
		err = &smithy.GenericAPIError{
			Code: "RetryOnNoSuchUpload",
			Message: fmt.Sprintf("RetryOnNoSuchUpload: %v attempts to retry resulted in %v", attempts,
				"NoSuchUpload"),
		}
	}
	return err
}

// chunk is an object identifier container which is used on MultiDelete
// operations. Since DeleteObjects API allows deleting objects up to 1000,
// splitting keys into multiple chunks is required.
type chunk struct {
	Bucket string
	Keys   []types.ObjectIdentifier
}

// calculateChunks calculates chunks for given URL channel and returns
// read-only chunk channel.
func (s *S3) calculateChunks(ch <-chan *url.URL) <-chan chunk {
	chunkch := make(chan chunk)

	go func() {
		defer close(chunkch)

		var keys []types.ObjectIdentifier
		initKeys := func() {
			keys = make([]types.ObjectIdentifier, 0)
		}

		var bucket string
		for url := range ch {
			bucket = url.Bucket

			objid := types.ObjectIdentifier{Key: aws.String(url.Path)}
			keys = append(keys, objid)
			if len(keys) == deleteObjectsMax {
				chunkch <- chunk{
					Bucket: bucket,
					Keys:   keys,
				}
				initKeys()
			}
		}

		if len(keys) > 0 {
			chunkch <- chunk{
				Bucket: bucket,
				Keys:   keys,
			}
		}
	}()

	return chunkch
}

// Delete is a single object delete operation.
func (s *S3) Delete(ctx context.Context, url *url.URL) error {
	chunk := chunk{
		Bucket: url.Bucket,
		Keys: []types.ObjectIdentifier{
			{Key: aws.String(url.Path)},
		},
	}

	resultch := make(chan *Object, 1)
	defer close(resultch)

	s.doDelete(ctx, chunk, resultch)
	obj := <-resultch
	return obj.Err
}

// doDelete deletes the given keys given by chunk. Results are piggybacked via
// the Object container.
func (s *S3) doDelete(ctx context.Context, chunk chunk, resultch chan *Object) {
	if s.dryRun {
		for _, k := range chunk.Keys {
			key := fmt.Sprintf("s3://%v/%v", chunk.Bucket, aws.ToString(k.Key))
			url, _ := url.New(key)
			resultch <- &Object{URL: url}
		}
		return
	}

	bucket := chunk.Bucket
	o, err := s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket:       aws.String(bucket),
		Delete:       &types.Delete{Objects: chunk.Keys},
		RequestPayer: s.RequestPayer(),
	})
	if err != nil {
		resultch <- &Object{Err: err}
		return
	}

	for _, d := range o.Deleted {
		key := fmt.Sprintf("s3://%v/%v", bucket, aws.ToString(d.Key))
		url, _ := url.New(key)
		resultch <- &Object{URL: url}
	}

	for _, e := range o.Errors {
		key := fmt.Sprintf("s3://%v/%v", bucket, aws.ToString(e.Key))
		url, _ := url.New(key)
		resultch <- &Object{
			URL: url,
			Err: fmt.Errorf(aws.ToString(e.Message)),
		}
	}
}

// MultiDelete is an asynchronous removal operation for multiple objects.
// It reads given url channel, creates multiple chunks and run these
// chunks in parallel. Each chunk may have at most 1000 objects since DeleteObjects
// API has a limitation.
// See: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html.
func (s *S3) MultiDelete(ctx context.Context, urlch <-chan *url.URL) <-chan *Object {
	resultch := make(chan *Object)

	go func() {
		sem := make(chan bool, 10)
		defer close(sem)
		defer close(resultch)

		chunks := s.calculateChunks(urlch)

		var wg sync.WaitGroup
		for chunk := range chunks {
			chunk := chunk

			wg.Add(1)
			sem <- true

			go func() {
				defer wg.Done()
				s.doDelete(ctx, chunk, resultch)
				<-sem
			}()
		}

		wg.Wait()
	}()

	return resultch
}

// ListBuckets is a blocking list-operation which gets bucket list and returns
// the buckets that match with given prefix.
func (s *S3) ListBuckets(ctx context.Context, prefix string) ([]Bucket, error) {
	o, err := s.client.ListBuckets(ctx, &s3.ListBucketsInput{})
	if err != nil {
		return nil, err
	}

	var buckets []Bucket
	for _, b := range o.Buckets {
		bucketName := aws.ToString(b.Name)
		if prefix == "" || strings.HasPrefix(bucketName, prefix) {
			buckets = append(buckets, Bucket{
				CreationDate: aws.ToTime(b.CreationDate),
				Name:         bucketName,
			})
		}
	}
	return buckets, nil
}

// MakeBucket creates an S3 bucket with the given name.
func (s *S3) MakeBucket(ctx context.Context, name string) error {
	if s.dryRun {
		return nil
	}
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(name),
	})
	return err
}

func (s *S3) Presign(ctx context.Context, from *url.URL, expire time.Duration) (string, error) {
	input := &s3.GetObjectInput{
		Bucket:       aws.String(from.Bucket),
		Key:          aws.String(from.Path),
		RequestPayer: s.RequestPayer(),
	}
	if from.VersionID != "" {
		input.VersionId = aws.String(from.VersionID)
	}
	out, err := s.presign.PresignGetObject(ctx, input, s3.WithPresignExpires(expire))
	if err != nil {
		return "", err
	}
	return out.URL, nil
}

func (s *S3) HeadBucket(ctx context.Context, url *url.URL) error {
	_, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(url.Bucket),
	})
	return err
}

func (s *S3) HeadObject(ctx context.Context, url *url.URL) (*Object, *Metadata, error) {
	input := &s3.HeadObjectInput{
		Bucket:       aws.String(url.Bucket),
		Key:          aws.String(url.Path),
		RequestPayer: s.RequestPayer(),
	}
	if url.VersionID != "" {
		input.VersionId = aws.String(url.VersionID)
	}
	output, err := s.client.HeadObject(ctx, input)
	if err != nil {
		if errHasCode(err, "NotFound") {
			return nil, nil, &ErrGivenObjectNotFound{ObjectAbsPath: url.Absolute()}
		}
		return nil, nil, err
	}
	storageClassStr := "STANDARD"
	if output.StorageClass != "" {
		storageClassStr = string(output.StorageClass)
	}
	obj := &Object{
		URL:          url,
		ModTime:      output.LastModified,
		Etag:         strings.Trim(aws.ToString(output.ETag), `"`),
		Size:         aws.ToInt64(output.ContentLength),
		StorageClass: StorageClass(storageClassStr),
	}
	metadata := &Metadata{
		ContentType:      aws.ToString(output.ContentType),
		EncryptionMethod: string(output.ServerSideEncryption),
		UserDefined:      output.Metadata,
	}
	return obj, metadata, nil
}

func (s *S3) SetBucketVersioning(ctx context.Context, versioningStatus, bucket string) error {
	if s.dryRun {
		return nil
	}
	_, err := s.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatus(versioningStatus),
		},
	})
	return err
}

func (s *S3) GetBucketVersioning(ctx context.Context, bucket string) (string, error) {
	output, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{
		Bucket: aws.String(bucket),
	})
	if err != nil || output.Status == "" {
		return "", err
	}
	return string(output.Status), nil
}

// RemoveBucket removes an S3 bucket with the given name.
func (s *S3) RemoveBucket(ctx context.Context, name string) error {
	if s.dryRun {
		return nil
	}

	_, err := s.client.DeleteBucket(ctx, &s3.DeleteBucketInput{
		Bucket: aws.String(name),
	})
	return err
}

var insecureHTTPClient = &http.Client{
	Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		Proxy:           http.ProxyFromEnvironment,
	},
}

func supportsTransferAcceleration(endpoint urlpkg.URL) bool {
	return endpoint.Hostname() == transferAccelEndpoint
}
func IsGoogleEndpoint(endpoint urlpkg.URL) bool {
	return endpoint.Hostname() == gcsEndpoint
}

// isVirtualHostStyle reports whether the given endpoint supports S3 virtual
// host style bucket name resolving. If a custom S3 API compatible endpoint is
// given, resolve the bucketname from the URL path.
func isVirtualHostStyle(endpoint urlpkg.URL) bool {
	return endpoint == sentinelURL || supportsTransferAcceleration(endpoint) || IsGoogleEndpoint(endpoint)
}
func errHasCode(err error, code string) bool {
	if err == nil || code == "" {
		return false
	}

	var ae smithy.APIError
	if errors.As(err, &ae) {
		if ae.ErrorCode() == code {
			return true
		}
	}

	var bucketNotFoundErr manager.BucketNotFound
	if errors.As(err, &bucketNotFoundErr) {
		if err.Error() == code {
			return true
		}
	}

	return false

}

// IsCancelationError reports whether given error is a storage related
// cancelation error.
func IsCancelationError(err error) bool {
	return errHasCode(err, "RequestCanceled")
}

// generate a retry ID for this upload attempt
func generateRetryID() string {
	num, _ := rand.Int(rand.Reader, big.NewInt(math.MaxInt64))
	return num.String()
}

type EventStreamDecoder interface {
	Decode() ([]byte, error)
}

type JSONDecoder struct {
	decoder *json.Decoder
}

func NewJSONDecoder(reader io.Reader) EventStreamDecoder {
	return &JSONDecoder{decoder: json.NewDecoder(reader)}
}

func (jd *JSONDecoder) Decode() ([]byte, error) {
	var val json.RawMessage
	err := jd.decoder.Decode(&val)
	if err != nil {
		return nil, err
	}
	return val, nil
}

type CsvDecoder struct {
	decoder   *csv.Reader
	delimiter string
}

func NewCsvDecoder(reader io.Reader) EventStreamDecoder {
	csvDecoder := &CsvDecoder{
		decoder:   csv.NewReader(reader),
		delimiter: ",",
	}
	csvDecoder.decoder.LazyQuotes = true
	return csvDecoder
}

func (cd *CsvDecoder) Decode() ([]byte, error) {
	res, err := cd.decoder.Read()
	if err != nil {
		return nil, err
	}
	result := []byte{}
	for i, str := range res {
		if i != len(res)-1 {
			str = fmt.Sprintf("%s%s", str, cd.delimiter)
		}
		result = append(result, []byte(str)...)
	}
	return result, nil
}
