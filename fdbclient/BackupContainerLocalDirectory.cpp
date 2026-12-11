/*
 * BackupContainerLocalDirectory.cpp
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

#include "BackupContainerLocalDirectory.h"
#include "fdbrpc/AsyncFileEncrypted.h"
#include "fdbrpc/AsyncFileReadAhead.h"
#include "flow/IAsyncFile.h"
#include "flow/FaultInjection.h"
#include "flow/Platform.h"
#include "flow/UnitTest.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/SimulatorProcessInfo.h"

namespace {

class BackupFile : public IBackupFile, ReferenceCounted<BackupFile> {
public:
	BackupFile(const std::string& fileName, Reference<IAsyncFile> file, const std::string& finalFullPath)
	  : IBackupFile(fileName), m_file(file), m_writeOffset(0), m_finalFullPath(finalFullPath),
	    m_blockSize(CLIENT_KNOBS->BACKUP_LOCAL_FILE_WRITE_BLOCK) {
		if (buggify()) {
			m_blockSize = deterministicRandom()->randomInt(100, 20000);
		}
		m_buffer.reserve(m_buffer.arena(), m_blockSize);
	}

	Future<Void> appendImpl(const void* data, size_t len) override {
		m_buffer.append(m_buffer.arena(), (const uint8_t*)data, static_cast<int>(len));

		if (m_buffer.size() >= m_blockSize) {
			return flush(m_blockSize);
		}

		return Void();
	}

	Future<Void> flush(int size) {
		// Avoid empty write
		if (size == 0) {
			return Void();
		}

		ASSERT(size <= m_buffer.size());

		// Keep a reference to the old buffer
		Standalone<VectorRef<uint8_t>> old = m_buffer;
		// Make a new buffer, initialized with the excess bytes over the block size from the old buffer
		m_buffer = Standalone<VectorRef<uint8_t>>(old.slice(size, old.size()));

		// Write the old buffer to the underlying file and update the write offset
		Future<Void> r = uncancellable(holdWhile(old, m_file->write(old.begin(), size, m_writeOffset)));
		m_writeOffset += size;

		INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::flush");

		return r;
	}

	static Future<Void> finish_impl(Reference<BackupFile> f) {
		co_await f->flush(f->m_buffer.size());
		co_await f->m_file->truncate(f->size()); // Some IAsyncFile implementations extend in whole block sizes.
		co_await f->m_file->sync();
		std::string name = f->m_file->getFilename();
		f->m_file.clear();
		co_await IAsyncFileSystem::filesystem()->renameFile(name, f->m_finalFullPath);

		INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::finish");
	}

	int64_t size() const override { return m_buffer.size() + m_writeOffset; }

	Future<Void> finish() override { return finish_impl(Reference<BackupFile>::addRef(this)); }

	void addref() override { return ReferenceCounted<BackupFile>::addref(); }
	void delref() override { return ReferenceCounted<BackupFile>::delref(); }

private:
	Reference<IAsyncFile> m_file;
	Standalone<VectorRef<uint8_t>> m_buffer;
	int64_t m_writeOffset;
	std::string m_finalFullPath;
	int m_blockSize;
};

static Future<BackupContainerFileSystem::FilesAndSizesT>
listFiles_impl(std::string path, std::string m_path, std::function<bool(std::string const&)> folderPathFilter) {
	// Backup filters use paths from the container root, including the listing prefix (e.g. "plogs/").
	std::function<bool(std::string const&)> directoryFilter;
	if (folderPathFilter) {
		directoryFilter = [trim = m_path.size() + 1, filter = std::move(folderPathFilter)](const std::string& dir) {
			auto relative = dir.substr(trim);
#ifdef _WIN32
			std::replace(relative.begin(), relative.end(), '\\', '/');
#endif
			return filter(relative);
		};
	}
	std::vector<std::string> files;
	co_await platform::findFilesRecursivelyAsync(joinPath(m_path, path), &files, std::move(directoryFilter));

	BackupContainerFileSystem::FilesAndSizesT results;

	// Remove .lnk files from results, they are a side effect of a backup that was *read* during simulation.  See
	// openFile() above for more info on why they are created.
	if (g_network->isSimulated()) {
		files.erase(std::remove_if(files.begin(),
		                           files.end(),
		                           [](std::string const& f) { return StringRef(f).endsWith(".lnk"_sr); }),
		            files.end());
	}

	for (const auto& f : files) {
		// Hide .part or .temp files.
		StringRef s(f);
		if (!s.endsWith(".part"_sr) && !s.endsWith(".temp"_sr))
			results.push_back({ f.substr(m_path.size() + 1), ::fileSize(f) });
	}

	INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::listFiles");

	co_return results;
}

// Names passed to the file operations below are relative to the container directory and are joined onto it with
// joinPath(), which does not resolve "..".  Reject any name that could resolve outside the container and, unless
// allowContainerRoot, any name that resolves to the container directory itself.
void validatePathInContainer(const std::string& path, const std::string& containerPath, bool allowContainerRoot) {
	if (relativePathIsContained(path) && (allowContainerRoot || cleanPath(path) != ".")) {
		return;
	}
	TraceEvent(SevWarnAlways, "BackupContainerLocalDirectoryInvalidPath")
	    .detail("Path", path)
	    .detail("ContainerPath", containerPath);
	throw backup_invalid_info();
}

} // namespace

void BackupContainerLocalDirectory::addref() {
	return ReferenceCounted<BackupContainerLocalDirectory>::addref();
}
void BackupContainerLocalDirectory::delref() {
	return ReferenceCounted<BackupContainerLocalDirectory>::delref();
}

std::string BackupContainerLocalDirectory::getURLFormat() {
	return "file://</path/to/base/dir/>";
}

BackupContainerLocalDirectory::BackupContainerLocalDirectory(const std::string& url,
                                                             const Optional<std::string>& encryptionKeyFileName,
                                                             int encryptionBlockSize) {
	setEncryptionKey(encryptionKeyFileName);
	this->encryptionBlockSize = encryptionBlockSize;

	std::string path;
	if (url.find("file://") != 0) {
		TraceEvent(SevWarn, "BackupContainerLocalDirectory")
		    .detail("Description", "Invalid URL for BackupContainerLocalDirectory")
		    .detail("URL", url);
	}

	path = url.substr(7);
	// Remove trailing slashes on path
	path.erase(path.find_last_not_of("\\/") + 1);

	std::string absolutePath = abspath(path);

	if (!g_network->isSimulated() && path != absolutePath) {
		if (CLIENT_KNOBS->BACKUP_CONTAINER_LOCAL_ALLOW_RELATIVE_PATH) {
			path = absolutePath;
		} else {
			TraceEvent(SevWarn, "BackupContainerLocalDirectory")
			    .detail("Description", "Backup path must be absolute (e.g. file:///some/path)")
			    .detail("URL", url)
			    .detail("Path", path)
			    .detail("AbsolutePath", absolutePath);
			// throw io_error();
			IBackupContainer::lastOpenError =
			    format("Backup path '%s' must be the absolute path '%s'", path.c_str(), absolutePath.c_str());
			throw backup_invalid_url();
		}
	}

	// Finalized path written to will be will be <path>/backup-<uid>
	m_path = path;
}

Future<std::vector<std::string>> BackupContainerLocalDirectory::listURLs(const std::string& url) {
	std::string path;
	if (url.find("file://") != 0) {
		TraceEvent(SevWarn, "BackupContainerLocalDirectory")
		    .detail("Description", "Invalid URL for BackupContainerLocalDirectory")
		    .detail("URL", url);
	}

	path = url.substr(7);
	// Remove trailing slashes on path
	path.erase(path.find_last_not_of("\\/") + 1);

	std::string absolutePath = abspath(path);

	if (!g_network->isSimulated() && path != absolutePath) {
		if (CLIENT_KNOBS->BACKUP_CONTAINER_LOCAL_ALLOW_RELATIVE_PATH) {
			path = absolutePath;
		} else {
			TraceEvent(SevWarn, "BackupContainerLocalDirectory")
			    .detail("Description", "Backup path must be absolute (e.g. file:///some/path)")
			    .detail("URL", url)
			    .detail("Path", path)
			    .detail("AbsolutePath", absolutePath);
			throw io_error();
		}
	}
	std::vector<std::string> dirs = platform::listDirectories(path);
	std::vector<std::string> results;

	for (const auto& r : dirs) {
		if (r == "." || r == "..")
			continue;
		results.push_back(std::string("file://") + joinPath(path, r));
	}

	return results;
}

Future<Void> BackupContainerLocalDirectory::create() {
	if (usesEncryption()) {
		return encryptionSetupComplete();
	}
	// No directory should be created here because create() can be called by any process working with the container URL,
	// such as fdbbackup. Since "local directory" containers are by definition local to the machine they are
	// accessed from, the container's creation (in this case the creation of a directory) must be ensured prior to
	// every file creation, which is done in openFile(). Creating the directory here will result in unnecessary
	// directories being created on machines that run fdbbackup but not agents.
	return Void();
}

Future<bool> BackupContainerLocalDirectory::exists() {
	return directoryExists(m_path);
}

Future<Reference<IAsyncFile>> BackupContainerLocalDirectory::readFile(const std::string& path) {
	validatePathInContainer(path, m_path, /*allowContainerRoot=*/false);
	int flags = IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED;
	INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::readFile");
	// Simulation does not properly handle opening the same file from multiple machines using a shared filesystem,
	// so create a symbolic link to make each file opening appear to be unique.  This could also work in production
	// but only if the source directory is writeable which shouldn't be required for a restore.
	std::string fullPath = joinPath(m_path, path);
#ifndef _WIN32
	if (g_network->isSimulated()) {
		if (!fileExists(fullPath)) {
			throw file_not_found();
		}

		if (g_simulator->getCurrentProcess()->uid == UID()) {
			TraceEvent(SevError, "BackupContainerReadFileOnUnsetProcessID").log();
		}
		std::string uniquePath = fullPath + "." + g_simulator->getCurrentProcess()->uid.toString() + ".lnk";
		unlink(uniquePath.c_str());
		ASSERT(symlink(basename(path).c_str(), uniquePath.c_str()) == 0);
		fullPath = uniquePath;
	}
// Opening cached mode forces read/write mode at a lower level, overriding the readonly request.  So cached mode
// can't be used because backup files are read-only.  Cached mode can only help during restore task retries handled
// by the same process that failed the first task execution anyway, which is a very rare case.
#endif
	Future<Reference<IAsyncFile>> f = IAsyncFileSystem::filesystem()->open(fullPath, flags, 0644);
	// Skip encryption for properties/ folder
	if (usesEncryption() && !StringRef(path).startsWith("properties/"_sr)) {
		f = encryptedFile(f, AsyncFileEncrypted::Mode::READ_ONLY);
	}

	if (g_network->isSimulated()) {
		int blockSize = 0;
		// Extract block size from the filename, if present
		size_t lastComma = path.find_last_of(',');
		if (lastComma != path.npos) {
			blockSize = atoi(path.substr(lastComma + 1).c_str());
		}
		if (blockSize <= 0) {
			blockSize = deterministicRandom()->randomInt(1e4, 1e6);
		}
		if (deterministicRandom()->random01() < .01) {
			blockSize /= deterministicRandom()->randomInt(1, 3);
		}
		ASSERT(blockSize > 0);

		return map(f, [=](Reference<IAsyncFile> fr) -> Reference<IAsyncFile> {
			int readAhead = deterministicRandom()->randomInt(0, 3);
			int reads = deterministicRandom()->randomInt(1, 3);
			int cacheSize = deterministicRandom()->randomInt(0, 3);
			return makeReference<AsyncFileReadAheadCache>(fr, blockSize, readAhead, reads, cacheSize);
		});
	}

	return f;
}

Future<Reference<IBackupFile>> BackupContainerLocalDirectory::writeFile(const std::string& path) {
	validatePathInContainer(path, m_path, /*allowContainerRoot=*/false);
	INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::writeFile");
	int flags = IAsyncFile::OPEN_NO_AIO | IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_CREATE |
	            IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_READWRITE;
	std::string fullPath = joinPath(m_path, path);
	platform::createDirectory(parentDirectory(fullPath));
	std::string temp = fullPath + "." + deterministicRandom()->randomUniqueID().toString() + ".temp";
	Future<Reference<IAsyncFile>> f = IAsyncFileSystem::filesystem()->open(temp, flags, 0644);
	// Skip encryption for properties/ folder
	if (usesEncryption() && !StringRef(path).startsWith("properties/"_sr)) {
		f = encryptedFile(f, AsyncFileEncrypted::Mode::APPEND_ONLY);
	}
	return map(f, [=](Reference<IAsyncFile> file) -> Reference<IBackupFile> {
		return makeReference<BackupFile>(path, file, fullPath);
	});
}

Future<Void> BackupContainerLocalDirectory::writeEntireFile(const std::string& path, const std::string& contents) {
	return writeEntireFileFallback(path, contents);
}

Future<Void> BackupContainerLocalDirectory::deleteFile(const std::string& path) {
	validatePathInContainer(path, m_path, /*allowContainerRoot=*/false);
	::deleteFile(joinPath(m_path, path));
	INJECT_BLOB_FAULT(http_request_failed, "BackupContainerLocalDirectory::deleteFile");
	return Void();
}

Future<BackupContainerFileSystem::FilesAndSizesT> BackupContainerLocalDirectory::listFiles(
    const std::string& path,
    std::function<bool(std::string const&)> folderPathFilter) {
	validatePathInContainer(path, m_path, /*allowContainerRoot=*/true);
	return listFiles_impl(path, m_path, std::move(folderPathFilter));
}

Future<Void> BackupContainerLocalDirectory::deleteContainer(int* pNumDeleted) {
	// In order to avoid deleting some random directory due to user error, first describe the backup
	// and make sure it has something in it.
	return map(describeBackup(false, invalidVersion), [=](BackupDescription const& desc) {
		// If the backup has no snapshots and no logs then it's probably not a valid backup
		if (desc.snapshots.empty() && !desc.minLogBegin.present())
			throw backup_invalid_url();

		int count = platform::eraseDirectoryRecursive(m_path);
		if (pNumDeleted != nullptr)
			*pNumDeleted = count;

		return Void();
	});
}

std::string BackupContainerLocalDirectory::getLocation() const {
	return "file://" + m_path;
}

TEST_CASE("/backup/containers/localdir/filterSubdirectories") {
	auto url = format("file://%s/fdb_backups/%llx", params.getDataDir().c_str(), timer_int());
	auto bc = makeReference<BackupContainerLocalDirectory>(url, Optional<std::string>(), 0);
	co_await bc->create();

	// Two partitioned logs on opposite sides of a version directory boundary.
	constexpr Version boundary = 100000000000LL;
	auto left = co_await bc->writeTaggedLogFile(boundary - 1, boundary + 1, 10, 0, 1);
	co_await left->finish();
	auto right = co_await bc->writeTaggedLogFile(boundary + 1, boundary + 2, 10, 0, 1);
	co_await right->finish();

	auto all = co_await bc->listFiles("plogs/", nullptr);
	ASSERT_EQ(all.size(), 2);
	// Reject the common parent. Its two child directories must never reach the filter.
	std::vector<std::string> visited;
	auto skipped = co_await bc->listFiles("plogs/", [&](const std::string& dir) {
		visited.push_back(dir);
		return false;
	});
	ASSERT(skipped.empty());
	ASSERT_EQ(visited.size(), 1);
	ASSERT_EQ(visited.front(), "plogs/0000");

	auto selected = co_await bc->listFiles("plogs/", [](const std::string& dir) { return dir != "plogs/0000/0000"; });
	ASSERT_EQ(selected.size(), 1);
	ASSERT_EQ(basename(selected.front().first), basename(right->getFileName()));

	// The log starting in the previous directory still covers the requested version.
	auto logs = co_await bc->listLogFiles(boundary, boundary, MutationLogType::PARTITIONED_LOG);
	ASSERT_EQ(logs.size(), 1);
	ASSERT_EQ(logs.front().beginVersion, boundary - 1);
	co_await bc->deleteContainer(nullptr);
}

TEST_CASE("/backup/containers/localdir/rejectsEscapingPaths") {
	// Nothing is read or written: every name below is rejected before the container directory is touched.
	auto bc = makeReference<BackupContainerLocalDirectory>(
	    "file:///nonexistent-fdb-backup-container-test", Optional<std::string>(), 0);

	auto expectRejected = [](std::function<void()> op) {
		try {
			op();
		} catch (Error& e) {
			ASSERT_EQ(e.code(), error_code_backup_invalid_info);
			return;
		}
		ASSERT(false);
	};

	for (const char* path : { "../x", "a/../../x", "/etc/passwd" }) {
		expectRejected([&] { (void)bc->readFile(path); });
		expectRejected([&] { (void)bc->writeFile(path); });
		expectRejected([&] { (void)bc->deleteFile(path); });
		expectRejected([&] { (void)bc->listFiles(path, nullptr); });
	}

	// Names that resolve to the container directory itself are only allowed for listing.
	for (const char* path : { "", ".", "a/.." }) {
		expectRejected([&] { (void)bc->readFile(path); });
		expectRejected([&] { (void)bc->writeFile(path); });
		expectRejected([&] { (void)bc->deleteFile(path); });
	}

	return Void();
}
