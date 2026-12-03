// siesta::tls over siesta::net. Certificates are made in memory by the test.

#include <siesta/net.hpp>
#include <siesta/tls.hpp>
#include <siesta/siesta.hpp>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <chrono>
#include <system_error>
#include <cstdio>
#include <cstdlib>
#include <string>

using namespace siesta;
using namespace std::chrono_literals;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                 \
            std::abort();                                                                                              \
        }                                                                                                              \
    } while (0)

// --- a CA and a server certificate for localhost / 127.0.0.1 ------------------

struct pki {
    std::string ca_pem, cert_pem, key_pem;
};

static std::string pem_of(X509* x) {
    BIO* b = BIO_new(BIO_s_mem());
    PEM_write_bio_X509(b, x);
    char* p;
    long n = BIO_get_mem_data(b, &p);
    std::string s(p, static_cast<std::size_t>(n));
    BIO_free(b);
    return s;
}
static std::string pem_of(EVP_PKEY* k) {
    BIO* b = BIO_new(BIO_s_mem());
    PEM_write_bio_PrivateKey(b, k, nullptr, nullptr, 0, nullptr, nullptr);
    char* p;
    long n = BIO_get_mem_data(b, &p);
    std::string s(p, static_cast<std::size_t>(n));
    BIO_free(b);
    return s;
}

static void add_ext(X509* x, X509* issuer, int nid, const char* value) {
    X509V3_CTX ctx;
    X509V3_set_ctx_nodb(&ctx);
    X509V3_set_ctx(&ctx, issuer, x, nullptr, nullptr, 0);
    X509_EXTENSION* e = X509V3_EXT_conf_nid(nullptr, &ctx, nid, value);
    CHECK(e);
    X509_add_ext(x, e, -1);
    X509_EXTENSION_free(e);
}

static X509* make_cert(const char* cn, EVP_PKEY* key, X509* issuer, EVP_PKEY* issuer_key, bool ca, long serial) {
    X509* x = X509_new();
    X509_set_version(x, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(x), serial);
    X509_gmtime_adj(X509_getm_notBefore(x), -3600);
    X509_gmtime_adj(X509_getm_notAfter(x), 86400);
    X509_set_pubkey(x, key);
    X509_NAME* name = X509_get_subject_name(x);
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(cn), -1, -1, 0);
    X509_set_issuer_name(x, issuer ? X509_get_subject_name(issuer) : name);
    X509* iss = issuer ? issuer : x;
    if (ca) {
        add_ext(x, iss, NID_basic_constraints, "critical,CA:TRUE");
        add_ext(x, iss, NID_key_usage, "critical,keyCertSign,cRLSign");
    } else {
        add_ext(x, iss, NID_basic_constraints, "critical,CA:FALSE");
        add_ext(x, iss, NID_ext_key_usage, "serverAuth");
        add_ext(x, iss, NID_subject_alt_name, "DNS:localhost,IP:127.0.0.1");
    }
    CHECK(X509_sign(x, issuer_key ? issuer_key : key, EVP_sha256()) > 0);
    return x;
}

static pki make_pki() {
    EVP_PKEY* ca_key = EVP_EC_gen("P-256");
    EVP_PKEY* key = EVP_EC_gen("P-256");
    X509* ca = make_cert("siesta test CA", ca_key, nullptr, nullptr, true, 1);
    X509* cert = make_cert("localhost", key, ca, ca_key, false, 2);
    pki p{pem_of(ca), pem_of(cert), pem_of(key)};
    X509_free(cert);
    X509_free(ca);
    EVP_PKEY_free(key);
    EVP_PKEY_free(ca_key);
    return p;
}

static const pki& certs() {
    static const pki p = make_pki();
    return p;
}

static tls::context server_context() {
    tls::context c(tls::role::server);
    c.use_certificate_chain(certs().cert_pem);
    c.use_private_key(certs().key_pem);
    return c;
}
static tls::context client_context(bool trust = true) {
    tls::context c(tls::role::client);
    if (trust)
        c.add_certificate_authority(certs().ca_pem);
    return c;
}

// --- tests ---------------------------------------------------------------------

// Echoes until the peer's close_notify, then sends its own.
static task<void> tls_echo_server(tls::context& ctx, net::tcp_listener& l) {
    tls::stream s(ctx, co_await l.accept());
    co_await s.handshake();
    char buf[4096];
    for (;;) {
        std::size_t n = co_await s.read_some(std::span<char>(buf));
        if (n == 0)
            break;
        co_await s.write(std::string_view(buf, n));
    }
    co_await s.shutdown();
}

static task<void> echo(std::string server_name) {
    auto sctx = server_context();
    auto cctx = client_context();
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(tls_echo_server(sctx, l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    co_await c.handshake(server_name);
    co_await c.write("hello over tls");
    char buf[32];
    CHECK(co_await c.read(std::span<char>(buf, 14)) == 14);
    CHECK(std::string_view(buf, 14) == "hello over tls");
    co_await c.shutdown();
    CHECK(co_await c.read_some(std::span<char>(buf)) == 0); // the server's close_notify
    co_await group.join();
}

static void test_echo() {
    run(echo("localhost"));
    run(echo("127.0.0.1")); // the certificate's IP address
    thread_pool pool(4);
    run(pool, echo("localhost"));
    pool.join();
}

static task<bool> handshake_fails(bool trust, std::string server_name) {
    auto sctx = server_context();
    auto cctx = client_context(trust);
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](tls::context& ctx, net::tcp_listener& l) -> task<void> {
        tls::stream s(ctx, co_await l.accept());
        try {
            co_await s.handshake();
        } catch (const std::system_error&) { // the client's alert (tls::error), or its reset
        }
    }(sctx, l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    bool failed = false;
    try {
        co_await c.handshake(server_name);
    } catch (const tls::error&) {
        failed = true;
    }
    c.next_layer().close();
    co_await group.join();
    co_return failed;
}

static void test_verification() {
    CHECK(run(handshake_fails(false, "localhost")));  // unknown CA
    CHECK(run(handshake_fails(true, "example.com"))); // wrong name
    CHECK(run(handshake_fails(true, "10.0.0.1")));    // wrong IP
    CHECK(!run(handshake_fails(true, "localhost")));
}

// 8 MB each way at once: one task writes while another reads.
static task<void> full_duplex() {
    auto sctx = server_context();
    auto cctx = client_context();
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn(tls_echo_server(sctx, l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    co_await c.handshake("localhost");
    constexpr std::size_t size = 8 << 20;
    std::string out(size, '\0');
    for (std::size_t i = 0; i < size; ++i)
        out[i] = static_cast<char>(i * 31 + 7);
    task_scope writer(ex);
    writer.spawn([](tls::stream<>& c, const std::string& out) -> task<void> {
        for (std::size_t off = 0; off < out.size(); off += 100'000)
            co_await c.write(std::string_view(out).substr(off, 100'000));
    }(c, out));
    std::string in(size, '\0');
    CHECK(co_await c.read(std::span<char>(in)) == size);
    co_await writer.join();
    CHECK(in == out);
    co_await c.shutdown();
    char b[1];
    CHECK(co_await c.read_some(std::span<char>(b)) == 0);
    co_await group.join();
}

static void test_full_duplex() {
    run(full_duplex());
    thread_pool pool(4);
    run(pool, full_duplex());
    pool.join();
}

// The server drops TCP without close_notify.
static task<void> unclean_close(bool allow) {
    auto sctx = server_context();
    auto cctx = client_context();
    if (allow)
        cctx.allow_unclean_close();
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](tls::context& ctx, net::tcp_listener& l) -> task<void> {
        tls::stream s(ctx, co_await l.accept());
        co_await s.handshake();
        co_await s.write("bye");
        s.next_layer().close(); // no close_notify
    }(sctx, l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    co_await c.handshake("localhost");
    char buf[8];
    CHECK(co_await c.read(std::span<char>(buf, 3)) == 3);
    bool error = false;
    std::size_t n = 99;
    try {
        n = co_await c.read_some(std::span<char>(buf));
    } catch (const tls::error& e) {
        error = e.code().value() == SSL_R_UNEXPECTED_EOF_WHILE_READING;
    }
    CHECK(allow ? n == 0 && !error : error);
    co_await group.join();
}

static void test_unclean_close() {
    run(unclean_close(false));
    run(unclean_close(true));
}

static task<void> alpn() {
    auto sctx = server_context();
    sctx.set_alpn({"http/1.1"});
    auto cctx = client_context();
    cctx.set_alpn({"h2", "http/1.1"});
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](tls::context& ctx, net::tcp_listener& l) -> task<void> {
        tls::stream s(ctx, co_await l.accept());
        co_await s.handshake();
        CHECK(s.alpn_protocol() == "http/1.1");
    }(sctx, l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    co_await c.handshake("localhost");
    CHECK(c.alpn_protocol() == "http/1.1");
    co_await group.join();
}

// A server that accepts TCP but never answers: the handshake times out,
// and the stream is usable for nothing but closing.
static task<void> handshake_timeout() {
    auto cctx = client_context();
    net::tcp_listener l(net::endpoint::loopback());
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](net::tcp_listener& l) -> task<void> {
        auto s = co_await l.accept();
        char b[4096];
        try {
            while (co_await s.read_some(std::span<char>(b)) > 0) // never answers; until the client goes
                ;
        } catch (const std::system_error&) { // it left the ClientHello unread: a reset
        }
    }(l));
    tls::stream c(cctx, co_await net::tcp_stream::connect(l.local_endpoint()));
    bool timed_out = false;
    try {
        co_await with_timeout(c.handshake("localhost"), 50ms);
    } catch (const timeout_error&) {
        timed_out = true;
    }
    CHECK(timed_out);
    c.next_layer().close();
    co_await group.join();
}

// TLS over a Unix socket pair, both ends in one task tree.
static task<void> over_unix() {
    auto sctx = server_context();
    auto cctx = client_context();
    auto ab = net::unix_stream::pair();
    auto& [a, b] = ab;
    tls::stream<net::unix_stream> server(sctx, std::move(a));
    tls::stream<net::unix_stream> client(cctx, std::move(b));
    auto ex = co_await this_task::executor();
    task_scope group(ex);
    group.spawn([](tls::stream<net::unix_stream>& s) -> task<void> {
        co_await s.handshake();
        co_await s.write("pong");
    }(server));
    co_await client.handshake("localhost");
    char buf[4];
    CHECK(co_await client.read(std::span<char>(buf)) == 4 && std::string_view(buf, 4) == "pong");
    co_await group.join();
}

int main() {
    test_echo();
    test_verification();
    test_full_duplex();
    test_unclean_close();
    run(alpn());
    run(handshake_timeout());
    run(over_unix());
    std::puts("tls: all tests passed");
}
