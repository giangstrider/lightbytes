#include "lb/net/http.hpp"

#include <curl/curl.h>

namespace lb::net {

namespace {

std::size_t append_body(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
  auto* out = static_cast<std::string*>(userdata);
  out->append(ptr, size * nmemb);
  return size * nmemb;
}

}  // namespace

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
  curl_easy_setopt(curl, CURLOPT_TIMEOUT, request.timeout_seconds);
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

}  // namespace lb::net
