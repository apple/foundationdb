/*
 * CWorkload.c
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

// gcc -shared CWorkload.c -Ibindings/c/ -lfdb_c -o libc_workload.so

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include "foundationdb/CWorkload.h"

typedef int fdb_error_t;
typedef void (*FDBCallback)(FDBFuture* future, void* callback_parameter);
typedef struct FDB_transaction FDBTransaction;
fdb_error_t fdb_future_set_callback(FDBFuture* future, FDBCallback callback, void* callback_parameter);
void fdb_future_destroy(FDBFuture* future);
fdb_error_t fdb_database_create_transaction(FDBDatabase* database, FDBTransaction** out_transaction);
void fdb_transaction_destroy(FDBTransaction* transaction);

typedef struct CWorkload {
	char* name;
	int client_id;
	FDBWorkloadContext context;
} CWorkload;

typedef struct DelayParameter {
	CWorkload* workload;
	double expected;
	double start;
	FDBPromise done;
} DelayParameter;

typedef struct DatabaseLifetimeParameter {
	FDBDatabase* database;
	FDBPromise done;
} DatabaseLifetimeParameter;

#define BIND(W) CWorkload* this = (CWorkload*)W
#define WITH(C, M, ...) (C).vt->M((C).inner, ##__VA_ARGS__)
#define EXPORT extern __attribute__((visibility("default")))

static void delay_callback(void* f, DelayParameter* param) {
	BIND(param->workload);
	printf("c_delayed(%s_%d): expected: %.3f, elapsed: %.3f\n",
	       this->name,
	       this->client_id,
	       param->expected,
	       WITH(this->context, now) - param->start);
	WITH(param->done, send, true);
	WITH(param->done, free);
	free(param);
}

static void delayed_database_access(FDBFuture* future, void* raw_param) {
	DatabaseLifetimeParameter* param = (DatabaseLifetimeParameter*)raw_param;
	FDBTransaction* transaction = NULL;
	fdb_error_t error = fdb_database_create_transaction(param->database, &transaction);
	if (error == 0) {
		fdb_transaction_destroy(transaction);
	}
	WITH(param->done, send, error == 0);
	WITH(param->done, free);
	fdb_future_destroy(future);
	free(param);
}

static void schedule_database_access(CWorkload* workload, FDBDatabase* database, FDBPromise done) {
	DatabaseLifetimeParameter* param = malloc(sizeof(DatabaseLifetimeParameter));
	param->database = database;
	param->done = done;
	FDBFuture* future = WITH(workload->context, delay, 1.0);
	if (fdb_future_set_callback(future, delayed_database_access, param) != 0) {
		fdb_future_destroy(future);
		WITH(done, send, false);
		WITH(done, free);
		free(param);
	}
}

static void workload_setup(OpaqueWorkload* raw_workload, FDBDatabase* db, FDBPromise done) {
	BIND(raw_workload);
	if (strcmp(this->name, "DatabaseLifetime") == 0) {
		schedule_database_access(this, db, done);
		return;
	}
	printf("c_setup(%s_%d)\n", this->name, this->client_id);
	FDBStringPair details[2] = {
		{ .key = "Layer", .val = "C" },
		{ .key = "Stage", .val = "setup" },
	};
	WITH(this->context, trace, FDBSeverity_Debug, "Test", details, 2);
	WITH(done, send, true);
	WITH(done, free);
}
static void workload_start(OpaqueWorkload* raw_workload, FDBDatabase* db, FDBPromise done) {
	BIND(raw_workload);
	if (strcmp(this->name, "DatabaseLifetime") == 0) {
		schedule_database_access(this, db, done);
		return;
	}
	printf("c_start(%s_%d)\n", this->name, this->client_id);
	FDBStringPair details[2] = {
		{ .key = "Layer", .val = "C" },
		{ .key = "Stage", .val = "start" },
	};
	WITH(this->context, trace, FDBSeverity_Debug, "Test", details, 2);

	double amount = 100 + this->client_id * 10;
	DelayParameter* param = malloc(sizeof(DelayParameter));
	param->workload = this;
	param->expected = amount;
	param->start = WITH(this->context, now);
	param->done = done;
	FDBFuture* f = WITH(this->context, delay, amount);
	fdb_future_set_callback(f, (FDBCallback)delay_callback, param);
}
static void workload_check(OpaqueWorkload* raw_workload, FDBDatabase* db, FDBPromise done) {
	BIND(raw_workload);
	if (strcmp(this->name, "DatabaseLifetime") == 0) {
		schedule_database_access(this, db, done);
		return;
	}
	printf("c_check(%s_%d)\n", this->name, this->client_id);
	FDBStringPair details[2] = {
		{ .key = "Layer", .val = "C" },
		{ .key = "Stage", .val = "check" },
	};
	WITH(this->context, trace, FDBSeverity_Debug, "Test", details, 2);
	WITH(done, send, true);
	WITH(done, free);
}
static void workload_getMetrics(OpaqueWorkload* raw_workload, FDBMetrics out) {
	BIND(raw_workload);
	printf("c_getMetrics(%s_%d)\n", this->name, this->client_id);
	WITH(out, reserve, 8);
	WITH(out, push, (FDBMetric){ .key = "test", .val = 42., .avg = false });
}
static double workload_getCheckTimeout(OpaqueWorkload* raw_workload) {
	BIND(raw_workload);
	printf("c_getCheckTimeout(%s_%d)\n", this->name, this->client_id);
	return 3000.;
};
static void workload_free(OpaqueWorkload* raw_workload) {
	BIND(raw_workload);
	printf("c_free(%s_%d)\n", this->name, this->client_id);
	free(this->name);
	free(this);
}

static struct FDBWorkload_VT CWorkload_vt = {
	.free = workload_free,
	.setup = workload_setup,
	.start = workload_start,
	.check = workload_check,
	.getMetrics = workload_getMetrics,
	.getCheckTimeout = workload_getCheckTimeout,
};

EXPORT FDBWorkload workloadCFactory(const char* borrow_name, FDBWorkloadContext context) {
	int len = strlen(borrow_name) + 1;
	char* name = (char*)malloc(len);
	memcpy(name, borrow_name, len);

	int client_id = WITH(context, clientId);
	int client_count = WITH(context, clientCount);
	printf("workloadCFactory(%s)[%d/%d]: client_version: %d, server_version: %d\n",
	       name,
	       client_id,
	       client_count,
	       FDB_WORKLOAD_API_VERSION,
	       context.api_version);

	FDBString my_c_option;
	my_c_option = WITH(context, getOption, "my_c_option", "null");
	printf("my_c_option: \"%s\"\n", my_c_option.inner);
	WITH(my_c_option, free);
	my_c_option = WITH(context, getOption, "my_c_option", "null");
	printf("my_c_option: \"%s\"\n", my_c_option.inner);
	WITH(my_c_option, free);

	CWorkload* workload = (CWorkload*)malloc(sizeof(CWorkload));
	workload->name = name;
	workload->client_id = client_id;
	workload->context = context;

	return (FDBWorkload){
		.api_version = FDB_WORKLOAD_API_VERSION,
		.inner = (OpaqueWorkload*)workload,
		.vt = &CWorkload_vt,
	};
}
