/*
 * AzureBlobStoreListing.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "AzureBlobStore.h"

#include <charconv>
#include <limits>
#include <string_view>
#include <boost/url/encode.hpp>
#include <boost/url/pct_string_view.hpp>
#include <boost/url/rfc/unreserved_chars.hpp>
#include "flow/CoroUtils.h"
#include "flow/UnitTest.h"
#include "flow/genericactors.h"
#include "rapidxml/rapidxml.hpp"

namespace {

struct ListingPage {
	IBlobStoreEndpoint::ListResult blobs;
	std::vector<std::string> containers;
	std::string nextMarker;
};

rapidxml::xml_node<>* requiredChild(rapidxml::xml_node<>* parent, const char* name) {
	auto* child = parent->first_node(name);
	if (!child || child->next_sibling(name)) {
		throw http_bad_response();
	}
	return child;
}

std::string listedName(rapidxml::xml_node<>* entry) {
	auto* node = requiredChild(entry, "Name");
	if (!node->value_size() || node->first_node()) {
		throw http_bad_response();
	}
	// Azure marks only those names it had to escape for XML. A literal '+' or '%2F' is otherwise part of the key.
	std::string name(node->value(), node->value_size());
	if (auto* encoded = node->first_attribute("Encoded"); encoded && std::string_view(encoded->value()) == "true") {
		auto value = boost::urls::make_pct_string_view(name);
		if (!value) {
			throw http_bad_response();
		}
		name = value->decode();
	}
	if (name.find('\0') != std::string::npos) {
		throw http_bad_response();
	}
	return name;
}

ListingPage parseListing(std::string content,
                         bool listContainers,
                         const std::string& prefix,
                         Optional<char> delimiter) {
	rapidxml::xml_document<> doc;
	try {
		doc.parse<rapidxml::parse_no_data_nodes | rapidxml::parse_validate_closing_tags>(content.data());
	} catch (const rapidxml::parse_error&) {
		throw http_bad_response();
	}

	auto* root = requiredChild(&doc, "EnumerationResults");
	auto* entries = requiredChild(root, listContainers ? "Containers" : "Blobs");
	auto* marker = requiredChild(root, "NextMarker");
	if (root != doc.first_node() || root->next_sibling() || marker->first_node()) {
		throw http_bad_response();
	}
	ListingPage page;
	page.nextMarker.assign(marker->value(), marker->value_size());
	for (auto* entry = entries->first_node(); entry; entry = entry->next_sibling()) {
		const std::string_view type(entry->name(), entry->name_size());
		auto name = listedName(entry);
		// Recursive deletion uses the names from this stream directly.
		if (!name.starts_with(prefix)) {
			throw http_bad_response();
		}
		if (listContainers && type == "Container") {
			page.containers.push_back(std::move(name));
		} else if (!listContainers && type == "Blob") {
			auto* length = requiredChild(requiredChild(entry, "Properties"), "Content-Length");
			int64_t size;
			const char* end = length->value() + length->value_size();
			auto parsed = std::from_chars(length->value(), end, size);
			if (length->first_node() || parsed.ec != std::errc() || parsed.ptr != end || size < 0) {
				throw http_bad_response();
			}
			page.blobs.objects.push_back({ std::move(name), size });
		} else if (!listContainers && type == "BlobPrefix" && delimiter.present() && name.size() > prefix.size() &&
		           name.back() == delimiter.get()) {
			page.blobs.commonPrefixes.push_back(std::move(name));
		} else {
			throw http_bad_response();
		}
	}
	return page;
}

std::string queryValue(const std::string& value) {
	return boost::urls::encode(value, boost::urls::unreserved_chars);
}

AsyncResult<ListingPage> fetchPage(Reference<AzureBlobStoreEndpoint> endpoint,
                                   std::string resource,
                                   std::string marker,
                                   bool listContainers,
                                   std::string prefix,
                                   Optional<char> delimiter) {
	resource += "&maxresults=" + std::to_string(CLIENT_KNOBS->BLOBSTORE_LIST_MAX_KEYS_PER_PAGE);
	if (!marker.empty()) {
		resource += "&marker=" + queryValue(marker);
	}
	co_await endpoint->concurrentLists.take();
	FlowLock::Releaser release(endpoint->concurrentLists, 1);
	co_await endpoint->requestRateList->getAllowance(1);
	auto response = co_await endpoint->doRequest("GET", resource, {}, nullptr, 0, { 200, 404 });
	if (response->code == 404) {
		throw resource_not_found();
	}
	auto page = parseListing(std::move(response->data.content), listContainers, prefix, delimiter);
	if (!marker.empty() && page.nextMarker == marker) {
		throw http_bad_response();
	}
	co_return page;
}

} // namespace

Future<Void> AzureBlobStoreEndpoint::listObjectsStream(std::string const& bucket,
                                                       PromiseStream<ListResult> results,
                                                       Optional<std::string> prefix,
                                                       Optional<char> delimiter,
                                                       int maxDepth,
                                                       std::function<bool(std::string const&)> recurseFilter) {
	auto self = Reference<AzureBlobStoreEndpoint>::addRef(this);
	const std::string container = bucket;
	const std::string path = prefix.orDefault("");
	// An unrestricted recursive walk can use a single flat, paginated listing.
	if (maxDepth == std::numeric_limits<int>::max() && !recurseFilter) {
		delimiter = Optional<char>();
	}
	std::string resource = "/" + container + "?restype=container&comp=list";
	if (!path.empty()) {
		resource += "&prefix=" + queryValue(path);
	}
	if (delimiter.present()) {
		resource += "&delimiter=" + queryValue(std::string(1, delimiter.get()));
	}
	std::string marker;
	do {
		auto page = co_await fetchPage(self, resource, marker, false, path, delimiter);
		marker = std::move(page.nextMarker);
		std::vector<Future<Void>> children;
		if (maxDepth > 0) {
			for (const auto& child : page.blobs.commonPrefixes) {
				if (!recurseFilter || recurseFilter(child)) {
					children.push_back(
					    self->listObjectsStream(container, results, child, delimiter, maxDepth - 1, recurseFilter));
				}
			}
			page.blobs.commonPrefixes.clear();
		}
		results.send(std::move(page.blobs));
		co_await waitForAll(children);
	} while (!marker.empty());
}

AsyncResult<std::vector<std::string>> AzureBlobStoreEndpoint::listBuckets() {
	auto self = Reference<AzureBlobStoreEndpoint>::addRef(this);
	std::vector<std::string> containers;
	std::string marker;
	do {
		auto page = co_await fetchPage(self, "/?comp=list", marker, true, "", {});
		marker = std::move(page.nextMarker);
		containers.insert(containers.end(), page.containers.begin(), page.containers.end());
	} while (!marker.empty());
	co_return containers;
}

TEST_CASE("/backup/azure/listing") {
	auto page = parseListing("<EnumerationResults><Blobs>"
	                         "<Blob><Name>data/a+b%2F</Name><Properties><Content-Length>4294967296</Content-Length>"
	                         "</Properties></Blob><BlobPrefix><Name Encoded=\"true\">data%2Fb%2F</Name></BlobPrefix>"
	                         "</Blobs><NextMarker>a+b/%=&amp;</NextMarker></EnumerationResults>",
	                         false,
	                         "data/",
	                         '/');
	ASSERT_EQ(page.blobs.objects.size(), size_t{ 1 });
	ASSERT_EQ(page.blobs.objects[0].size, int64_t{ 4294967296LL });
	ASSERT_EQ(page.blobs.objects[0].name, std::string("data/a+b%2F"));
	ASSERT_EQ(page.blobs.commonPrefixes.size(), size_t{ 1 });
	ASSERT_EQ(page.blobs.commonPrefixes[0], std::string("data/b/"));
	ASSERT_EQ(queryValue(page.nextMarker), std::string("a%2Bb%2F%25%3D%26"));
	auto last = parseListing("<EnumerationResults><Containers><Container><Name>backup</Name></Container>"
	                         "</Containers><NextMarker/></EnumerationResults>",
	                         true,
	                         "",
	                         {});
	ASSERT(last.nextMarker.empty());
	ASSERT_EQ(last.containers.size(), size_t{ 1 });
	ASSERT_EQ(last.containers[0], std::string("backup"));
	return Void();
}

TEST_CASE("/backup/azure/invalidListing") {
	for (const auto* body :
	     { "<Blobs/>",
	       "<Blobs></Broken><NextMarker/>",
	       "<Blobs><Blob><Name>data/a</Name></Blob></Blobs><NextMarker/>",
	       "<Blobs><Blob><Name>data/a</Name><Properties><Content-Length>1x</Content-Length></Properties></Blob>"
	       "</Blobs><NextMarker/>",
	       "<Blobs><Blob><Name>other/a</Name><Properties><Content-Length>0</Content-Length></Properties></Blob>"
	       "</Blobs><NextMarker/>",
	       "<Blobs><BlobPrefix><Name>data/</Name></BlobPrefix></Blobs><NextMarker/>" }) {
		try {
			parseListing(std::string("<EnumerationResults>") + body + "</EnumerationResults>", false, "data/", '/');
			ASSERT(false);
		} catch (Error& e) {
			ASSERT_EQ(e.code(), error_code_http_bad_response);
		}
	}
	return Void();
}
