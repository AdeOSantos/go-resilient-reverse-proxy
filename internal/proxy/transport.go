package proxy

import (
	"net"
	"net/http"
	"sync"
	"time"
)

// NewTransport returns the http.Transport used for every upstream.
//
// http.DefaultTransport keeps only 2 idle connections per host, so a busy
// proxy ends up opening a fresh TCP (and TLS) connection for most requests.
// Here the idle pool is much bigger and connections stay open longer.
//
// Per-request deadlines come from the route timeout, set on the request
// context in the router. The timeouts here are only backstops for the
// connection-level steps.
func NewTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		// Never pick up HTTP_PROXY from the environment by accident.
		Proxy:       nil,
		DialContext: dialer.DialContext,

		ForceAttemptHTTP2:     true,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// bufferSize matches what httputil.ReverseProxy uses when it has no pool.
const bufferSize = 32 << 10

// bufferPool hands out 32KB copy buffers to httputil.ReverseProxy.
//
// The pool stores *[bufferSize]byte instead of []byte. Putting a slice into a
// sync.Pool boxes its header in an interface and that allocates on every Put,
// which would defeat the purpose. An array pointer fits in the interface
// as is.
type bufferPool struct {
	pool sync.Pool
}

func newBufferPool() *bufferPool {
	return &bufferPool{pool: sync.Pool{
		New: func() any { return new([bufferSize]byte) },
	}}
}

func (p *bufferPool) Get() []byte {
	return p.pool.Get().(*[bufferSize]byte)[:]
}

func (p *bufferPool) Put(b []byte) {
	if cap(b) < bufferSize {
		return // not one of ours
	}
	p.pool.Put((*[bufferSize]byte)(b[:bufferSize]))
}
