#include "lb/net/http.hpp"

#include <curl/curl.h>

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <thread>

namespace lb::net {

namespace {

std::size_t append_body(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  auto* out = static_cast<std::string*>(userdata);
  out->append(ptr, size * nmemb);
  return size * nmemb;
}

std::size_t collect_header(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  const std::size_t len = size * nmemb;
  auto* out = static_cast<std::map<std::string, std::string>*>(userdata);
  const std::string_view line(ptr, len);
  const auto colon = line.find(':');
  // Status lines and the blank separator have no colon; there is nothing to keep.
  if (colon != std::string_view::npos) {
    std::string name(line.substr(0, colon));
    std::transform(name.begin(), name.end(), name.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    auto value = line.substr(colon + 1);
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.remove_prefix(1);
    while (!value.empty() && (value.back() == '\r' || value.back() == '\n')) value.remove_suffix(1);
    (*out)[std::move(name)] = std::string(value);
  }
  return len;
}

bool worth_retrying(long status) {
  switch (status) {
    case 408:  // request timeout
    case 429:  // too many requests
    case 500:
    case 502:
    case 503:  // S3 signals throttling here, as `SlowDown`
    case 504: return true;
    default: return false;
  }
}

// Deterministic jitter: a counter-driven spread rather than a PRNG, so a retry
// storm still de-synchronises without the behaviour becoming unreproducible.
std::chrono::milliseconds backoff(const RetryPolicy& policy, int attempt,
                                  const HttpResponse* response) {
  if (response != nullptr) {
    if (const auto after = response->header("retry-after")) {
      long secs = 0;
      const auto* first = after->data();
      if (std::from_chars(first, first + after->size(), secs).ec == std::errc{} && secs >= 0) {
        return std::min(std::chrono::milliseconds(secs * 1000), policy.cap);
      }
    }
  }
  auto delay = policy.base * (1 << std::min(attempt, 16));
  if (delay > policy.cap) delay = policy.cap;
  // Full jitter over [delay/2, delay], spread by attempt so concurrent callers
  // do not line up on the same instant.
  const auto half = delay / 2;
  const auto spread = half.count() == 0 ? std::chrono::milliseconds(0)
                                        : std::chrono::milliseconds((attempt * 37) % (half.count() + 1));
  return half + spread;
}

}  // namespace

std::optional<std::string> HttpResponse::header(const std::string& lowercase_name) const {
  const auto it = headers.find(lowercase_name);
  if (it == headers.end()) return std::nullopt;
  return it->second;
}

long upload_timeout_seconds(std::size_t body_bytes) {
  constexpr std::size_t kAssumedBytesPerSecond = 256u * 1024u;
  const auto scaled = static_cast<long>(body_bytes / kAssumedBytesPerSecond);
  return std::max(60L, scaled);
}

void global_init() {
  static const bool done = [] {
    curl_global_init(CURL_GLOBAL_DEFAULT);
    return true;
  }();
  (void)done;
}

HttpClient::HttpClient() { handle_ = curl_easy_init(); }

HttpClient::~HttpClient() {
  if (handle_ != nullptr) curl_easy_cleanup(static_cast<CURL*>(handle_));
}

HttpClient::HttpClient(HttpClient&& o) noexcept : handle_(o.handle_) { o.handle_ = nullptr; }

HttpClient& HttpClient::operator=(HttpClient&& o) noexcept {
  if (this != &o) {
    if (handle_ != nullptr) curl_easy_cleanup(static_cast<CURL*>(handle_));
    handle_ = o.handle_;
    o.handle_ = nullptr;
  }
  return *this;
}

std::expected<HttpResponse, Error> HttpClient::send(const HttpRequest& request,
                                                    ErrorClass error_class) {
  auto* curl = static_cast<CURL*>(handle_);
  if (curl == nullptr) {
    return std::unexpected(Error{ErrorClass::internal, "HTTP client not initialized"});
  }
  curl_easy_reset(curl);

  HttpResponse response;
  curl_easy_setopt(curl, CURLOPT_URL, request.url.c_str());
  curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, request.method.c_str());
  curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, append_body);
  curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response.body);
  curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, collect_header);
  curl_easy_setopt(curl, CURLOPT_HEADERDATA, &response.headers);
  curl_easy_setopt(curl, CURLOPT_TIMEOUT, request.timeout_seconds);
  curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 10L);
  // Abort a connection that has genuinely stalled, rather than letting the total
  // timeout be the only backstop — which would either kill healthy large uploads
  // or wait out the full timeout on a dead socket.
  curl_easy_setopt(curl, CURLOPT_LOW_SPEED_LIMIT, 1024L);
  curl_easy_setopt(curl, CURLOPT_LOW_SPEED_TIME, 30L);
  curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
  curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);

  if (!request.body.empty() || request.method == "POST" || request.method == "PUT") {
    curl_easy_setopt(curl, CURLOPT_POSTFIELDS, request.body.data());
    curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, static_cast<long>(request.body.size()));
  }

  curl_slist* headers = nullptr;
  for (const auto& h : request.headers) headers = curl_slist_append(headers, h.c_str());
  if (headers != nullptr) curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);

  const CURLcode rc = curl_easy_perform(curl);
  if (headers != nullptr) curl_slist_free_all(headers);
  if (rc != CURLE_OK) {
    return std::unexpected(Error{error_class, std::string("HTTP request failed: ") +
                                                  curl_easy_strerror(rc)});
  }
  curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response.status);
  return response;
}

std::expected<HttpResponse, Error> send_with_retry(HttpClient& client, const HttpRequest& request,
                                                  const RetryPolicy& policy,
                                                  ErrorClass error_class) {
  std::expected<HttpResponse, Error> last =
      std::unexpected(Error{error_class, "no attempt was made"});
  for (int attempt = 0; attempt < std::max(1, policy.max_attempts); ++attempt) {
    if (attempt > 0) std::this_thread::sleep_for(backoff(policy, attempt - 1,
                                                         last ? &*last : nullptr));
    last = client.send(request, error_class);
    if (!last) continue;             // transport error: retry
    if (!worth_retrying(last->status)) return last;
  }
  if (last && !last->ok()) {
    // Exhausted the schedule on a retryable status. Report it as a response, not
    // an error: the caller knows which statuses it can live with.
    return last;
  }
  return last;
}

}  // namespace lb::net
