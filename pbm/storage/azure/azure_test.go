package azure

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-backup-mongodb/pbm/storage"
)

func TestListDistinguishesMissingSizeFromZero(t *testing.T) {
	client, err := azblob.NewClientWithNoCredential("https://storage.example", &azblob.ClientOptions{
		ClientOptions: azcore.ClientOptions{Transport: blobListTransport{}},
	})
	require.NoError(t, err)

	b := &Blob{cfg: &Config{Container: "test"}, c: client}
	files, err := b.List("", "")
	require.NoError(t, err)
	require.Equal(t, []storage.FileInfo{
		{Name: "empty"},
		{Name: "unknown", NeedsStat: true},
		{Name: "no-properties", NeedsStat: true},
	}, files)
}

type blobListTransport struct{}

func (blobListTransport) Do(req *http.Request) (*http.Response, error) {
	const body = `<EnumerationResults><Blobs>
		<Blob><Name>empty</Name><Properties><Content-Length>0</Content-Length></Properties></Blob>
		<Blob><Name>unknown</Name><Properties></Properties></Blob>
		<Blob><Name>no-properties</Name></Blob>
	</Blobs></EnumerationResults>`
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/xml"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}, nil
}
