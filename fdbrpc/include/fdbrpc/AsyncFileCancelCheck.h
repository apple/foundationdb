/*
 * AsyncFileCancelCheck.h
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

#pragma once

#include <cstring>
#include <limits>

#include "flow/flow.h"
#include "flow/IAsyncFile.h"
#include "flow/Knobs.h"
#include "flow/Platform.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/SimulatorProcessInfo.h"

// Simulation-only wrapper that finds callers which free the buffer of a read or write that is still running.
//
// AsyncFileKAIO and AsyncFileEIO cannot stop an I/O once it is submitted, so after its caller is cancelled the I/O
// still writes into or reads from the caller's buffer. Simulated files stop cleanly instead. This wrapper issues each
// I/O into a buffer it owns and keeps it running when the caller stops waiting. If the caller drops the result before
// the I/O finishes, it reports the caller's stack, which runs through the coroutine whose frame is being destroyed.
// With SIM_FILE_CANCEL_CHECK = 2 it also does what a real file does when the I/O finishes: a read copies into the
// caller's buffer and a write reads it, which a sanitizer reports if the buffer was freed.
class AsyncFileCancelCheck final : public IAsyncFile, public ReferenceCounted<AsyncFileCancelCheck> {
public:
	static bool enabled() { return FLOW_KNOBS->SIM_FILE_CANCEL_CHECK > 0; }

	static Reference<IAsyncFile> wrap(Reference<IAsyncFile> file) { return makeReference<AsyncFileCancelCheck>(file); }

	explicit AsyncFileCancelCheck(Reference<IAsyncFile> file) : file(file) {}

	StringRef getClassName() override { return "AsyncFileCancelCheck"_sr; }
	void addref() override { ReferenceCounted<AsyncFileCancelCheck>::addref(); }
	void delref() override { ReferenceCounted<AsyncFileCancelCheck>::delref(); }

	Future<int> read(void* data, int length, int64_t offset) override {
		if (length <= 0) {
			return file->read(data, length, offset);
		}
		auto op = makeReference<Op>(true, data, length, offset, file->getFilename());
		op->allocate();
		runRead(Uncancellable(), op, file);
		return waitFor(op);
	}

	Future<Void> write(void const* data, int length, int64_t offset) override {
		if (length <= 0) {
			return file->write(data, length, offset);
		}
		auto op = makeReference<Op>(false, const_cast<void*>(data), length, offset, file->getFilename());
		// Write from a copy, since a simulated file can read the data after the caller is gone too
		op->allocate();
		memcpy(op->buffer, data, length);
		runWrite(Uncancellable(), op, file);
		return success(waitFor(op));
	}

	Future<Void> zeroRange(int64_t offset, int64_t length) override { return file->zeroRange(offset, length); }
	Future<Void> truncate(int64_t size) override { return file->truncate(size); }
	Future<Void> sync() override { return file->sync(); }
	Future<Void> flush() override { return file->flush(); }
	Future<int64_t> size() const override { return file->size(); }
	std::string getFilename() const override { return file->getFilename(); }
	Future<Void> readZeroCopy(void** data, int* length, int64_t offset) override {
		return file->readZeroCopy(data, length, offset);
	}
	void releaseZeroCopy(void* data, int length, int64_t offset) override {
		file->releaseZeroCopy(data, length, offset);
	}
	int64_t debugFD() const override { return file->debugFD(); }
	Reference<IRateControl> const& getRateControl() override { return file->getRateControl(); }
	void setRateControl(Reference<IRateControl> const& rc) override { file->setRateControl(rc); }

private:
	Reference<IAsyncFile> file;

	struct Op : ReferenceCounted<Op> {
		Op(bool isRead, void* callerData, int length, int64_t offset, std::string filename)
		  : isRead(isRead), callerData(callerData), length(length), offset(offset), filename(std::move(filename)),
		    process(g_simulator->getCurrentProcess()) {}

		bool isRead;
		void* callerData;
		int length;
		int64_t offset;
		std::string filename;
		ISimulator::ProcessInfo* process;
		Arena arena;
		uint8_t* buffer = nullptr;

		// Aligned buffers must be a whole number of 4K pages
		void allocate() {
			ASSERT_LE(length, std::numeric_limits<int>::max() - 4095);
			buffer = static_cast<uint8_t*>(arena.allocate4kAlignedBuffer((length + 4095) & ~4095));
		}
		Promise<int> result;
		bool finished = false;
		bool callerGone = false;
		bool excused = false;
	};

	// Memory of a process that is being killed or rebooted goes away with it, so nothing is left to corrupt
	static bool processDying(ISimulator::ProcessInfo* process) {
		return g_simulator->isStopped || process->failed || process->rebooting || process->shutdownSignal.isSet();
	}

	static void onCallerGone(Reference<Op> op) {
		op->callerGone = true;
		op->excused = processDying(op->process);
		if (op->excused) {
			return;
		}
		TraceEvent(SevError, "SimFileOpOutlivesCaller")
		    .detail("Op", op->isRead ? "Read" : "Write")
		    .detail("File", op->filename)
		    .detail("Offset", op->offset)
		    .detail("Length", op->length)
		    .detail("CallerStack", platform::get_backtrace());
	}

	static void touchLate(Reference<Op> op, int bytes) {
		if (op->excused || FLOW_KNOBS->SIM_FILE_CANCEL_CHECK < 2 || processDying(op->process)) {
			return;
		}
		if (op->isRead) {
			memcpy(op->callerData, op->buffer, bytes);
		} else {
			static volatile uint8_t sink;
			uint8_t accumulated = 0;
			for (int i = 0; i < op->length; i += 512) {
				accumulated ^= static_cast<const uint8_t*>(op->callerData)[i];
			}
			sink = accumulated;
		}
	}

	static Future<Void> runRead(Uncancellable, Reference<Op> op, Reference<IAsyncFile> file) {
		ErrorOr<int> r = co_await coro::errorOr(file->read(op->buffer, op->length, op->offset));
		op->finished = true;
		if (op->callerGone) {
			if (r.present()) {
				touchLate(op, r.get());
			}
		} else if (r.present()) {
			memcpy(op->callerData, op->buffer, r.get());
			op->result.send(r.get());
		} else {
			op->result.sendError(r.getError());
		}
	}

	static Future<Void> runWrite(Uncancellable, Reference<Op> op, Reference<IAsyncFile> file) {
		ErrorOr<Void> r = co_await coro::errorOr(file->write(op->buffer, op->length, op->offset));
		op->finished = true;
		if (op->callerGone) {
			touchLate(op, op->length);
		} else if (r.present()) {
			op->result.send(op->length);
		} else {
			op->result.sendError(r.getError());
		}
	}

	static Future<int> waitFor(Reference<Op> op) {
		try {
			co_return co_await op->result.getFuture();
		} catch (Error& e) {
			if (e.code() == error_code_actor_cancelled && !op->finished) {
				onCallerGone(op);
			}
			throw;
		}
	}
};
