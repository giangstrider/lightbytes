#include "lb/sink/gcp_auth.hpp"

#include <algorithm>
#include <fstream>
#include <sstream>

#include "lb/format/json.hpp"

namespace lb::sink {
namespace {

// A service-account key's `private_key` is JSON, so its newlines arrive as \n escapes. The
// JSON parser already unescapes them — this only exists to catch a key that was pasted into
// a config as a literal two-character "\n", which OpenSSL rejects with a message about the
// PEM header that sends people looking in the wrong place.
std::string normalise_pem(std::string pem) {
  std::string out;
  out.reserve(pem.size());
  for (std::size_t i = 0; i < pem.size(); ++i) {
    if (pem[i] == '\\' && i + 1 < pem.size() && pem[i + 1] == 'n') {
      out.push_back('\n');
      ++i;
    } else {
      out.push_back(pem[i]);
    }
  }
  return out;
}

}  // namespace

std::expected<ServiceAccountKey, Error> parse_service_account_key(std::string_view json) {
  auto doc = format::parse(json);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::config,
                                 "the service-account key is not valid JSON: " +
                                     doc.error().message});
  }
  ServiceAccountKey key;
  const auto get = [&](const char* name) -> std::optional<std::string> {
    const auto* v = doc->find(name);
    if (v == nullptr) return std::nullopt;
    const auto s = v->as_string();
    if (!s) return std::nullopt;
    return std::string(*s);
  };
  // `type` is checked because the two Google credential files an operator is likely to have
  // are a service-account key and a user OAuth client, and only the first works here. The
  // second fails much later with an unhelpful 400.
  if (const auto type = get("type"); type && *type != "service_account") {
    return std::unexpected(Error{
        ErrorClass::config,
        "the key file has type '" + *type +
            "'; this needs a service-account key (type \"service_account\"). An OAuth "
            "client-secret file will not work"});
  }
  if (const auto v = get("client_email")) {
    key.client_email = *v;
  } else {
    return std::unexpected(
        Error{ErrorClass::config, "the service-account key has no client_email"});
  }
  if (const auto v = get("private_key")) {
    key.private_key_pem = normalise_pem(*v);
  } else {
    return std::unexpected(
        Error{ErrorClass::config, "the service-account key has no private_key"});
  }
  if (const auto v = get("token_uri")) key.token_uri = *v;
  if (const auto v = get("project_id")) key.project_id = *v;
  return key;
}

std::expected<GcpTokenSource, Error> GcpTokenSource::create(std::string client_email,
                                                           const std::string& private_key_pem,
                                                           std::string scope,
                                                           std::string token_uri) {
  auto signer = RsaSigner::from_pem(private_key_pem);
  if (!signer) return std::unexpected(signer.error());
  GcpTokenSource src;
  src.signer_ = std::move(*signer);
  src.client_email_ = std::move(client_email);
  src.scope_ = std::move(scope);
  if (!token_uri.empty()) src.token_uri_ = std::move(token_uri);
  return src;
}

std::expected<GcpTokenSource, Error> GcpTokenSource::from_key_file(const std::string& path,
                                                                  std::string scope) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return std::unexpected(
        Error{ErrorClass::config, "cannot open the service-account key file: " + path});
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  auto key = parse_service_account_key(ss.str());
  if (!key) return std::unexpected(key.error());
  return create(key->client_email, key->private_key_pem, std::move(scope), key->token_uri);
}

std::expected<std::string, Error> GcpTokenSource::signed_assertion(
    std::int64_t now_unix, std::int64_t lifetime_seconds) const {
  if (!signer_) {
    return std::unexpected(Error{ErrorClass::internal, "token source has no key"});
  }
  const std::string header = R"({"alg":"RS256","typ":"JWT"})";
  // `aud` is the TOKEN ENDPOINT, not the API being called. Getting that wrong produces
  // "Invalid JWT: Token must be a short-lived token" or an audience mismatch, neither of
  // which points at the audience.
  const std::string claims = std::string("{\"iss\":\"") + format::escape(client_email_) +
                             "\",\"scope\":\"" + format::escape(scope_) + "\",\"aud\":\"" +
                             format::escape(token_uri_) +
                             "\",\"iat\":" + std::to_string(now_unix) +
                             ",\"exp\":" + std::to_string(now_unix + lifetime_seconds) + "}";
  return signer_->sign_jwt(header, claims);
}

bool GcpTokenSource::has_fresh_token(std::int64_t now_unix) const {
  return !cached_token_.empty() && now_unix < cached_until_;
}

std::expected<std::string, Error> GcpTokenSource::access_token(net::HttpClient& http,
                                                              std::int64_t now_unix) {
  if (has_fresh_token(now_unix)) return cached_token_;

  auto assertion = signed_assertion(now_unix);
  if (!assertion) return std::unexpected(assertion.error());

  net::HttpRequest req;
  req.method = "POST";
  req.url = token_uri_;
  req.headers.push_back("Content-Type: application/x-www-form-urlencoded");
  req.body = "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=" +
             *assertion;
  // A token exchange is idempotent by construction — the same assertion yields a token or an
  // error, never a side effect — so a blind retry is safe here.
  auto res = net::send_with_retry(http, req);
  if (!res) return std::unexpected(res.error());
  if (res->status != 200) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the token exchange returned HTTP " +
                                     std::to_string(res->status) + ": " + res->body});
  }
  auto doc = format::parse(res->body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the token response is not valid JSON: " +
                                     doc.error().message});
  }
  const auto* token = doc->find("access_token");
  const auto token_text = token != nullptr ? token->as_string() : std::nullopt;
  if (!token_text || token_text->empty()) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the token response carried no access_token"});
  }
  // Expiry from the server's own `expires_in`, reduced by the margin. Absent, assume the
  // documented hour — but still take the margin off it, because guessing longer than the
  // truth is the failure that hurts.
  std::int64_t expires_in = 3600;
  if (const auto* e = doc->find("expires_in")) {
    if (const auto n = e->as_u64()) expires_in = static_cast<std::int64_t>(*n);
  }
  cached_token_ = std::string(*token_text);
  cached_until_ = now_unix + std::max<std::int64_t>(1, expires_in - kTokenRefreshMarginSeconds);
  return cached_token_;
}

}  // namespace lb::sink
