package controller

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"k8s.io/client-go/transport"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// kubeletHTTPSClient lists the pods of the node from the /pods endpoint of the kubelet.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletHTTPSClient
type kubeletHTTPSClient struct {
	// httpRoundTripper sends the requests, with the token of the token file.
	httpRoundTripper http.RoundTripper
	// listPodsURI is the URL of the /pods endpoint.
	listPodsURI string
}

// newKubeletHTTPSClient returns a client of the kubelet at url that sends the token of tokenFile with each request.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: NewKubeletHTTPSClient
func newKubeletHTTPSClient(url, tokenFile string) *kubeletHTTPSClient {
	return &kubeletHTTPSClient{
		httpRoundTripper: transport.TokenSourceWrapTransport(projectedTokenFile(tokenFile))(&http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: true, //nolint:gosec // a kubelet can serve a self-signed certificate
			},
			TLSHandshakeTimeout:   transportTimeout,
			IdleConnTimeout:       transportTimeout,
			ResponseHeaderTimeout: transportTimeout,
		}),
		listPodsURI: strings.TrimRight(url, "/") + "/pods",
	}
}

// ListPods returns the pods of the /pods endpoint of the kubelet, or an error for a response that is not complete.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletHTTPSClient.ListPods
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletHTTPSClient.fetchPods
func (client *kubeletHTTPSClient) ListPods(ctx context.Context) ([]KubeletPod, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, client.listPodsURI, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create the request: %w", err)
	}

	req.Header.Add("Accept", "application/json")

	resp, err := client.httpRoundTripper.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send the request to %s: %w", client.listPodsURI, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))

		return nil, fmt.Errorf("the kubelet answered %s with %s: %s", client.listPodsURI, resp.Status, snippet)
	}

	pods, err := decodePodList(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the pod list of %s: %w", client.listPodsURI, err)
	}

	return pods, nil
}

// decodePodList reads a pod list one pod at a time, and returns the pods only for a complete list.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: decodePodList
func decodePodList(body io.Reader) ([]KubeletPod, error) {
	decoder := json.NewDecoder(body)

	if err := expectDelim(decoder, '{'); err != nil {
		return nil, fmt.Errorf("failed to read the start of the pod list: %w", err)
	}

	pods, err := decodePodListFields(decoder)
	if err != nil {
		return nil, fmt.Errorf("failed to read the fields of the pod list: %w", err)
	}

	if err := expectDelim(decoder, '}'); err != nil {
		return nil, fmt.Errorf("failed to read the end of the pod list: %w", err)
	}

	if err := expectEnd(decoder); err != nil {
		return nil, fmt.Errorf("failed to read past the pod list: %w", err)
	}

	return pods, nil
}

// decodePodListFields reads the fields of the pod list: it decodes the items, and skips the other fields.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: decodePodListFields
func decodePodListFields(decoder *json.Decoder) ([]KubeletPod, error) {
	var pods []KubeletPod

	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, fmt.Errorf("failed to read the name of a field: %w", unexpectedEOF(err))
		}

		if key != "items" {
			var skipped json.RawMessage
			if err := decoder.Decode(&skipped); err != nil {
				return nil, fmt.Errorf("failed to read the field %v: %w", key, err)
			}

			continue
		}

		pods, err = decodePodItems(decoder)
		if err != nil {
			return nil, fmt.Errorf("failed to read the items: %w", err)
		}
	}

	return pods, nil
}

// decodePodItems reads the items array, and reads null as an empty list, as json.Unmarshal does.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: decodePodItems
func decodePodItems(decoder *json.Decoder) ([]KubeletPod, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, fmt.Errorf("failed to read the start of the items: %w", unexpectedEOF(err))
	}

	if token == nil {
		return nil, nil
	}

	if token != json.Delim('[') {
		return nil, fmt.Errorf("the items are %v, not an array", token)
	}

	var pods []KubeletPod

	for decoder.More() {
		var item kubeletPodJSON
		if err := decoder.Decode(&item); err != nil {
			return nil, fmt.Errorf("failed to decode a pod: %w", err)
		}

		pods = append(pods, newKubeletPod(item))
	}

	if err := expectDelim(decoder, ']'); err != nil {
		return nil, fmt.Errorf("failed to read the end of the items: %w", err)
	}

	return pods, nil
}

// newKubeletPod returns the pod of item with its phase, its deletion and only its device annotation, also when empty.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: newKubeletPod
func newKubeletPod(item kubeletPodJSON) KubeletPod {
	annotation, hasAnnotation := item.Metadata.Annotations[incidentv1alpha1.PodDeviceAnnotationName]

	return KubeletPod{
		Namespace:     item.Metadata.Namespace,
		Name:          item.Metadata.Name,
		UID:           item.Metadata.UID,
		Phase:         item.Status.Phase,
		Annotation:    annotation,
		HasAnnotation: hasAnnotation,
		Terminating:   item.Metadata.DeletionTimestamp != nil,
	}
}

// expectDelim returns an error when the next token is not the delimiter want.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: expectDelim
func expectDelim(decoder *json.Decoder, want json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("failed to read %q: %w", want, unexpectedEOF(err))
	}

	if token != want {
		return fmt.Errorf("the token is %v, not %q", token, want)
	}

	return nil
}

// expectEnd returns an error for anything but white space after the pod list, as json.Unmarshal does.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: expectEnd
func expectEnd(decoder *json.Decoder) error {
	_, err := decoder.Token()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}

		return fmt.Errorf("failed to read a token: %w", err)
	}

	return fmt.Errorf("the body has data after the pod list: %w", sharederrors.ErrInvalid)
}

// unexpectedEOF returns io.ErrUnexpectedEOF for io.EOF: the body ends inside the pod list.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: unexpectedEOF
func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}

	return err
}
