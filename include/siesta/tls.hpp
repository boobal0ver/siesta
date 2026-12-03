#pragma once
// TLS over any siesta byte stream (OpenSSL; CMake target siesta::tls).
//
//   tls::context ctx(tls::role::client);              // system CAs, peer verified
//   tls::stream s(ctx, co_await net::tcp_stream::connect("example.com", 443));
//   co_await s.handshake("example.com");              // SNI + hostname check
//   co_await s.write("GET / HTTP/1.1\r\n...");
//   auto n = co_await s.read_some(buf);               // 0: the peer closed TLS (close_notify)
//   co_await s.shutdown();
//
//   tls::context srv(tls::role::server);
//   srv.use_certificate_chain(pem); srv.use_private_key(pem);
//   tls::stream c(srv, co_await listener.accept()); co_await c.handshake();
//
// OpenSSL runs on memory BIOs: it never touches the socket. Encrypted
// bytes go through the stream's own read_some / write, so every wait is an
// ordinary siesta wait (cancellable, on the task's executor).
//
// Full duplex: one task may read while another writes. OpenSSL calls are
// short and serialised by a mutex (never held across a suspension);
// writing out and reading in encrypted bytes are serialised by sync::mutex
// so records stay in order.
//
// A connection the peer drops without close_notify ends a read with an
// error (a truncation can't be told from a clean end), unless
// context::allow_unclean_close() was called (as many HTTP clients do).

#include <siesta/list_view.hpp>
#include <siesta/net.hpp>
#include <siesta/sync.hpp>
#include <siesta/task.hpp>

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace siesta::tls {

// OpenSSL's reason codes (ERR_GET_REASON) with its messages.
inline const std::error_category& category() noexcept {
    struct cat final : std::error_category {
        const char* name() const noexcept override { return "siesta.tls"; }
        std::string message(int e) const override {
            const char* r = ERR_reason_error_string(ERR_PACK(ERR_LIB_SSL, 0, e));
            return r ? r : "TLS error " + std::to_string(e);
        }
    };
    static const cat c;
    return c;
}

// A TLS failure: handshake, verification, a bad record, ...
struct error : std::system_error {
    using std::system_error::system_error;
};

namespace detail {

// The last OpenSSL error of this thread (and clears the queue).
[[noreturn]] inline void throw_openssl(const char* what) {
    unsigned long e = ERR_get_error();
    while (ERR_get_error()) // the first is the cause; drop the rest
        ;
    char buf[256] = {};
    if (e)
        ERR_error_string_n(e, buf, sizeof buf);
    throw error(static_cast<int>(e ? ERR_GET_REASON(e) : 0), category(),
                std::string(what) + (e ? std::string(": ") + buf : std::string()));
}

struct ssl_ctx_free {
    void operator()(SSL_CTX* c) const noexcept { SSL_CTX_free(c); }
};
struct ssl_free {
    void operator()(SSL* s) const noexcept { SSL_free(s); }
};
struct bio_free {
    void operator()(BIO* b) const noexcept { BIO_free(b); }
};

} // namespace detail

enum class role { client, server };

// Settings shared by many connections. Defaults: TLS 1.2 or newer; a
// client verifies the server against the system's CAs.
class context {
public:
    explicit context(role r) : role_(r), ctx_(SSL_CTX_new(r == role::client ? TLS_client_method() : TLS_server_method())) {
        if (!ctx_)
            detail::throw_openssl("SSL_CTX_new");
        SSL_CTX_set_min_proto_version(ctx_.get(), TLS1_2_VERSION);
        SSL_CTX_set_mode(ctx_.get(), SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
        if (r == role::client) {
            SSL_CTX_set_verify(ctx_.get(), SSL_VERIFY_PEER, nullptr);
            SSL_CTX_set_default_verify_paths(ctx_.get());
        }
    }

    role side() const noexcept { return role_; }

    // PEM text (not file names): the certificate, then its chain.
    void use_certificate_chain(std::string_view pem) {
        std::unique_ptr<BIO, detail::bio_free> b(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
        X509* cert = PEM_read_bio_X509_AUX(b.get(), nullptr, nullptr, nullptr);
        if (!cert || SSL_CTX_use_certificate(ctx_.get(), cert) != 1) {
            X509_free(cert);
            detail::throw_openssl("use_certificate_chain");
        }
        X509_free(cert);
        SSL_CTX_clear_chain_certs(ctx_.get());
        while (X509* ca = PEM_read_bio_X509(b.get(), nullptr, nullptr, nullptr))
            if (SSL_CTX_add0_chain_cert(ctx_.get(), ca) != 1) {
                X509_free(ca);
                detail::throw_openssl("use_certificate_chain");
            }
        ERR_clear_error(); // the end of the PEM text
    }
    void use_private_key(std::string_view pem) {
        std::unique_ptr<BIO, detail::bio_free> b(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
        EVP_PKEY* key = PEM_read_bio_PrivateKey(b.get(), nullptr, nullptr, nullptr);
        if (!key || SSL_CTX_use_PrivateKey(ctx_.get(), key) != 1) {
            EVP_PKEY_free(key);
            detail::throw_openssl("use_private_key");
        }
        EVP_PKEY_free(key);
        if (SSL_CTX_check_private_key(ctx_.get()) != 1)
            detail::throw_openssl("use_private_key");
    }
    void use_certificate_chain_file(const std::filesystem::path& path) {
        if (SSL_CTX_use_certificate_chain_file(ctx_.get(), path.c_str()) != 1)
            detail::throw_openssl("use_certificate_chain_file");
    }
    void use_private_key_file(const std::filesystem::path& path) {
        if (SSL_CTX_use_PrivateKey_file(ctx_.get(), path.c_str(), SSL_FILETYPE_PEM) != 1)
            detail::throw_openssl("use_private_key_file");
    }

    // Trust these CAs (PEM) in addition to the system's.
    void add_certificate_authority(std::string_view pem) {
        std::unique_ptr<BIO, detail::bio_free> b(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
        X509_STORE* store = SSL_CTX_get_cert_store(ctx_.get());
        int added = 0;
        while (X509* ca = PEM_read_bio_X509(b.get(), nullptr, nullptr, nullptr)) {
            X509_STORE_add_cert(store, ca);
            X509_free(ca);
            ++added;
        }
        ERR_clear_error();
        if (!added)
            throw error(0, category(), "add_certificate_authority: no certificate in the PEM text");
    }
    void load_verify_file(const std::filesystem::path& path) {
        if (SSL_CTX_load_verify_locations(ctx_.get(), path.c_str(), nullptr) != 1)
            detail::throw_openssl("load_verify_file");
    }

    // Peer verification: on by default for clients. A server that sets it
    // asks for, and requires, a client certificate.
    void set_verify_peer(bool on) {
        SSL_CTX_set_verify(ctx_.get(), on ? SSL_VERIFY_PEER | (role_ == role::server ? SSL_VERIFY_FAIL_IF_NO_PEER_CERT : 0)
                                          : SSL_VERIFY_NONE,
                           nullptr);
    }

    // Application protocols to offer (client) or accept (server), in order
    // of preference, e.g. {"h2", "http/1.1"}.
    void set_alpn(std::initializer_list<std::string_view> protocols) { set_alpn(std::span(protocols)); }
    template <string_range R>
    void set_alpn(R&& protocols) {
        alpn_.clear();
        for (std::string_view p : protocols) {
            alpn_.push_back(static_cast<unsigned char>(p.size()));
            alpn_.insert(alpn_.end(), p.begin(), p.end());
        }
        if (role_ == role::client) {
            if (SSL_CTX_set_alpn_protos(ctx_.get(), alpn_.data(), static_cast<unsigned>(alpn_.size())) != 0)
                detail::throw_openssl("set_alpn");
        } else {
            SSL_CTX_set_alpn_select_cb(
                ctx_.get(),
                [](SSL*, const unsigned char** out, unsigned char* outlen, const unsigned char* in, unsigned inlen,
                   void* arg) -> int {
                    auto* self = static_cast<context*>(arg);
                    unsigned char* o = nullptr;
                    if (SSL_select_next_proto(&o, outlen, self->alpn_.data(), static_cast<unsigned>(self->alpn_.size()), in,
                                              inlen) != OPENSSL_NPN_NEGOTIATED)
                        return SSL_TLSEXT_ERR_NOACK;
                    *out = o;
                    return SSL_TLSEXT_ERR_OK;
                },
                this);
        }
    }

    // A peer that closes the connection without close_notify ends reads
    // with 0 instead of an error.
    void allow_unclean_close(bool on = true) {
        if (on)
            SSL_CTX_set_options(ctx_.get(), SSL_OP_IGNORE_UNEXPECTED_EOF);
        else
            SSL_CTX_clear_options(ctx_.get(), SSL_OP_IGNORE_UNEXPECTED_EOF);
    }

    SSL_CTX* native_handle() const noexcept { return ctx_.get(); }

private:
    role role_;
    std::unique_ptr<SSL_CTX, detail::ssl_ctx_free> ctx_;
    std::vector<unsigned char> alpn_; // wire format
};

// TLS over a byte stream (net::tcp_stream, net::unix_stream, or anything
// with read_some / write of the same shape), which it owns. The context
// must outlive it. Movable while no operation is in progress.
template <class Stream = net::tcp_stream>
class stream {
public:
    stream(context& ctx, Stream next) : st_(std::make_unique<state>(std::move(next))) {
        st_->ssl.reset(SSL_new(ctx.native_handle()));
        if (!st_->ssl)
            detail::throw_openssl("SSL_new");
        BIO* in = BIO_new(BIO_s_mem());
        BIO* out = BIO_new(BIO_s_mem());
        if (!in || !out) {
            BIO_free(in);
            BIO_free(out);
            detail::throw_openssl("BIO_new");
        }
        BIO_set_mem_eof_return(in, -1);    // empty means "want more", until the transport ends
        SSL_set_bio(st_->ssl.get(), in, out); // owned by the SSL from here
        st_->in = in;
        st_->out = out;
        if (ctx.side() == role::client)
            SSL_set_connect_state(st_->ssl.get());
        else
            SSL_set_accept_state(st_->ssl.get());
    }
    stream(stream&&) noexcept = default;
    stream& operator=(stream&&) noexcept = default;

    // Client: server_name is sent (SNI) and the certificate must match it
    // (a host name or an IP address). Server: no argument.
    task<void> handshake(std::string_view server_name = {}) { return do_handshake(std::string(server_name)); }

    // Up to buf.size() bytes of plaintext; 0 once the peer has closed TLS.
    task<std::size_t> read_some(std::span<std::byte> buf) {
        if (buf.empty())
            co_return 0;
        int n = co_await perform(
            [ssl = st_->ssl.get(), buf] {
                std::size_t got = 0;
                int r = SSL_read_ex(ssl, buf.data(), buf.size(), &got);
                return r == 1 ? static_cast<int>(got) : 0;
            },
            "read", false);
        co_return static_cast<std::size_t>(n);
    }
    task<std::size_t> read_some(std::span<char> buf) { return read_some(std::as_writable_bytes(buf)); }

    // At least one byte, unless buf is empty.
    task<std::size_t> write_some(std::span<const std::byte> buf) {
        if (buf.empty())
            co_return 0;
        int n = co_await perform(
            [ssl = st_->ssl.get(), buf] {
                std::size_t done = 0;
                int r = SSL_write_ex(ssl, buf.data(), std::min<std::size_t>(buf.size(), 1 << 30), &done);
                return r == 1 ? static_cast<int>(done) : 0;
            },
            "write", true);
        co_return static_cast<std::size_t>(n);
    }
    task<std::size_t> write_some(std::string_view s) { return write_some(std::as_bytes(std::span(s))); }

    task<std::size_t> read(std::span<std::byte> buf) {
        std::size_t got = 0;
        while (got < buf.size()) {
            std::size_t n = co_await read_some(buf.subspan(got));
            if (n == 0)
                break;
            got += n;
        }
        co_return got;
    }
    task<std::size_t> read(std::span<char> buf) { return read(std::as_writable_bytes(buf)); }

    task<void> write(std::span<const std::byte> buf) {
        while (!buf.empty())
            buf = buf.subspan(co_await write_some(buf));
    }
    task<void> write(std::string_view s) { return write(std::as_bytes(std::span(s))); }

    // Sends close_notify. The transport stays open: close it, or read
    // until read_some returns 0 (the peer's close_notify).
    task<void> shutdown() {
        {
            std::lock_guard lk(st_->ssl_mutex);
            ERR_clear_error();
            if (SSL_shutdown(st_->ssl.get()) < 0) {
                int err = SSL_get_error(st_->ssl.get(), -1);
                if (err != SSL_ERROR_WANT_READ && err != SSL_ERROR_WANT_WRITE)
                    detail::throw_openssl("shutdown");
            }
        }
        co_await flush(true);
    }

    // Client, before handshake(): the protocols to offer on this connection,
    // instead of the context's (e.g. {"h2", "http/1.1"}).
    void set_alpn(std::initializer_list<std::string_view> protocols) { set_alpn(std::span(protocols)); }
    template <string_range R>
    void set_alpn(R&& protocols) {
        std::vector<unsigned char> wire;
        for (std::string_view p : protocols) {
            wire.push_back(static_cast<unsigned char>(p.size()));
            wire.insert(wire.end(), p.begin(), p.end());
        }
        std::lock_guard lk(st_->ssl_mutex);
        if (SSL_set_alpn_protos(st_->ssl.get(), wire.data(), static_cast<unsigned>(wire.size())) != 0)
            detail::throw_openssl("set_alpn");
    }

    // The protocol chosen with ALPN, or empty.
    std::string alpn_protocol() const {
        std::lock_guard lk(st_->ssl_mutex);
        const unsigned char* p = nullptr;
        unsigned n = 0;
        SSL_get0_alpn_selected(st_->ssl.get(), &p, &n);
        return std::string(reinterpret_cast<const char*>(p), n);
    }

    Stream& next_layer() noexcept { return st_->next; }
    SSL* native_handle() const noexcept { return st_->ssl.get(); }

private:
    task<void> do_handshake(std::string server_name) {
        if (!server_name.empty()) {
            std::lock_guard lk(st_->ssl_mutex);
            SSL* ssl = st_->ssl.get();
            SSL_set_tlsext_host_name(ssl, server_name.c_str());
            if (SSL_get_verify_mode(ssl) & SSL_VERIFY_PEER) {
                X509_VERIFY_PARAM* param = SSL_get0_param(ssl);
                X509_VERIFY_PARAM_set_hostflags(param, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
                if (X509_VERIFY_PARAM_set1_ip_asc(param, server_name.c_str()) != 1) { // not an IP: a host name
                    ERR_clear_error();
                    if (SSL_set1_host(ssl, server_name.c_str()) != 1)
                        detail::throw_openssl("SSL_set1_host");
                }
            }
        }
        co_await perform([ssl = st_->ssl.get()] { return SSL_do_handshake(ssl); }, "handshake", true);
    }

    struct state {
        explicit state(Stream s) : next(std::move(s)) {}
        Stream next;
        std::unique_ptr<SSL, detail::ssl_free> ssl;
        BIO* in = nullptr;  // encrypted bytes from the peer (owned by ssl)
        BIO* out = nullptr; // encrypted bytes for the peer (owned by ssl)
        std::mutex ssl_mutex;
        sync::mutex write_mutex, read_mutex;
        std::atomic<bool> flush_wanted{false};
        bool eof = false;
        char out_buf[16 * 1024 + 512];
        char in_buf[16 * 1024 + 512];
    };

    // Runs an SSL call until it completes, moving encrypted bytes between
    // the memory BIOs and the transport as OpenSSL asks. call() returns
    // > 0 on success, else 0 (then SSL_get_error decides). writer: the call
    // sends application data, and waits until it is out (backpressure);
    // a reader only makes sure its (rare) output gets sent, and never waits
    // for a writer that is blocked on a full socket.
    template <class Call>
    task<int> perform(Call call, const char* what, bool writer) {
        state& st = *st_;
        for (;;) {
            int r, err;
            {
                std::lock_guard lk(st.ssl_mutex);
                ERR_clear_error();
                r = call();
                err = r > 0 ? SSL_ERROR_NONE : SSL_get_error(st.ssl.get(), r);
                if (err == SSL_ERROR_SSL || err == SSL_ERROR_SYSCALL) {
                    if (err == SSL_ERROR_SYSCALL && !ERR_peek_error())
                        throw error(SSL_R_UNEXPECTED_EOF_WHILE_READING, category(),
                                    std::string(what) + ": the connection ended without close_notify");
                    detail::throw_openssl(what);
                }
            }
            co_await flush(writer); // whatever the call produced: handshake messages, records, alerts
            switch (err) {
            case SSL_ERROR_NONE:
                co_return r;
            case SSL_ERROR_ZERO_RETURN:
                co_return 0; // close_notify received
            case SSL_ERROR_WANT_READ:
                co_await fill();
                break;
            case SSL_ERROR_WANT_WRITE:
                break; // flushed above
            default:
                throw error(err, category(), std::string(what) + ": unexpected SSL_get_error " + std::to_string(err));
            }
        }
    }

    // Writes out everything OpenSSL has queued, in order. wait == false:
    // if another task is writing out right now, leave it to that one (it
    // sees flush_wanted and drains again before it lets go).
    task<void> flush(bool wait) {
        state& st = *st_;
        st.flush_wanted.store(true, std::memory_order_seq_cst);
        for (;;) {
            std::optional<sync::mutex::guard> lock;
            if (wait)
                lock.emplace(co_await st.write_mutex.lock());
            else if (auto l = st.write_mutex.try_lock())
                lock.emplace(std::move(*l));
            else
                co_return;
            while (st.flush_wanted.exchange(false, std::memory_order_seq_cst)) {
                for (;;) {
                    int n;
                    {
                        std::lock_guard lk(st.ssl_mutex);
                        n = BIO_read(st.out, st.out_buf, sizeof st.out_buf);
                    }
                    if (n <= 0)
                        break;
                    co_await st.next.write(std::span<const std::byte>(reinterpret_cast<const std::byte*>(st.out_buf),
                                                                      static_cast<std::size_t>(n)));
                }
            }
            lock.reset();
            // Someone may have asked after our last look but failed to get
            // the lock before we let go: go round again for them.
            if (!st.flush_wanted.load(std::memory_order_seq_cst))
                co_return;
            wait = false;
        }
    }

    // Reads more encrypted bytes from the transport (unless another task
    // just did).
    task<void> fill() {
        state& st = *st_;
        auto lock = co_await st.read_mutex.lock();
        {
            std::lock_guard lk(st.ssl_mutex);
            if (BIO_ctrl_pending(st.in) > 0 || st.eof)
                co_return;
        }
        std::size_t n =
            co_await st.next.read_some(std::span<std::byte>(reinterpret_cast<std::byte*>(st.in_buf), sizeof st.in_buf));
        std::lock_guard lk(st.ssl_mutex);
        if (n == 0) {
            st.eof = true;
            BIO_set_mem_eof_return(st.in, 0); // OpenSSL now sees the end
        } else {
            BIO_write(st.in, st.in_buf, static_cast<int>(n));
        }
    }

    std::unique_ptr<state> st_;
};

} // namespace siesta::tls
