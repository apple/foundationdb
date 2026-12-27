/*
 * ProcessClassRecruitment.cpp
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

#include "fdbserver/core/ProcessClassRecruitment.h"

namespace recruitment {

namespace {

Fitness statelessRoleFitness(ProcessClass::ClassType type,
                             ProcessClass::ClassType preferredClass,
                             ProcessClass::ClassType okayClass) {
	if (type == preferredClass) {
		return BestFit;
	}
	if (type == okayClass) {
		return OkayFit;
	}
	switch (type) {
	case ProcessClass::StatelessClass:
		return GoodFit;
	case ProcessClass::UnsetClass:
		return UnsetFit;
	case ProcessClass::CoordinatorClass:
	case ProcessClass::TesterClass:
	case ProcessClass::BlobWorkerClass:
		return NeverAssign;
	default:
		return WorstFit;
	}
}

} // namespace

Fitness machineClassFitness(ProcessClass const& processClass, ClusterRole role) {
	auto type = processClass.classType();
	switch (role) {
	case Storage:
		switch (type) {
		case ProcessClass::StorageClass:
			return BestFit;
		case ProcessClass::UnsetClass:
			return UnsetFit;
		case ProcessClass::TransactionClass:
		case ProcessClass::LogClass:
			return WorstFit;
		case ProcessClass::CoordinatorClass:
		case ProcessClass::TesterClass:
		case ProcessClass::BlobWorkerClass:
		default:
			return NeverAssign;
		}
	case TLog:
		switch (type) {
		case ProcessClass::LogClass:
			return BestFit;
		case ProcessClass::TransactionClass:
			return GoodFit;
		case ProcessClass::UnsetClass:
			return UnsetFit;
		case ProcessClass::StorageClass:
			return WorstFit;
		case ProcessClass::CoordinatorClass:
		case ProcessClass::TesterClass:
		case ProcessClass::BlobWorkerClass:
		default:
			return NeverAssign;
		}
	case CommitProxy:
		return statelessRoleFitness(type, ProcessClass::CommitProxyClass, ProcessClass::TransactionClass);
	case GrvProxy:
		return statelessRoleFitness(type, ProcessClass::GrvProxyClass, ProcessClass::TransactionClass);
	case Master:
		return statelessRoleFitness(type, ProcessClass::MasterClass, ProcessClass::TransactionClass);
	case Resolver:
		return statelessRoleFitness(type, ProcessClass::ResolutionClass, ProcessClass::TransactionClass);
	case LogRouter:
		return statelessRoleFitness(type, ProcessClass::LogRouterClass, ProcessClass::TransactionClass);
	case Backup:
		switch (type) {
		case ProcessClass::BackupClass:
			return BestFit;
		case ProcessClass::StatelessClass:
		case ProcessClass::LogRouterClass:
			return GoodFit;
		case ProcessClass::UnsetClass:
			return UnsetFit;
		case ProcessClass::TransactionClass:
			return OkayFit;
		case ProcessClass::CoordinatorClass:
		case ProcessClass::MasterClass:
		case ProcessClass::TesterClass:
		case ProcessClass::BlobWorkerClass:
			return NeverAssign;
		default:
			return WorstFit;
		}
	case ClusterController:
		switch (type) {
		case ProcessClass::ClusterControllerClass:
			return BestFit;
		case ProcessClass::StatelessClass:
			return GoodFit;
		case ProcessClass::UnsetClass:
			return UnsetFit;
		case ProcessClass::MasterClass:
		case ProcessClass::ResolutionClass:
		case ProcessClass::TransactionClass:
		case ProcessClass::CommitProxyClass:
		case ProcessClass::GrvProxyClass:
		case ProcessClass::LogRouterClass:
			return OkayFit;
		case ProcessClass::CoordinatorClass:
		case ProcessClass::TesterClass:
		case ProcessClass::BlobWorkerClass:
			return NeverAssign;
		default:
			return WorstFit;
		}
	case DataDistributor:
		return statelessRoleFitness(type, ProcessClass::DataDistributorClass, ProcessClass::MasterClass);
	case Ratekeeper:
		return statelessRoleFitness(type, ProcessClass::RatekeeperClass, ProcessClass::MasterClass);
	case ConsistencyScan:
		return statelessRoleFitness(type, ProcessClass::ConsistencyScanClass, ProcessClass::MasterClass);
	case BlobManager:
		return statelessRoleFitness(type, ProcessClass::BlobManagerClass, ProcessClass::MasterClass);
	case BlobWorker:
		switch (type) {
		case ProcessClass::BlobWorkerClass:
			return BestFit;
		default:
			return NeverAssign;
		}
	case BlobMigrator:
		switch (type) {
		case ProcessClass::StatelessClass:
			return GoodFit;
		case ProcessClass::MasterClass:
		case ProcessClass::BlobWorkerClass:
			return OkayFit;
		default:
			return NeverAssign;
		}
	case EncryptKeyProxy:
		return statelessRoleFitness(type, ProcessClass::EncryptKeyProxyClass, ProcessClass::MasterClass);
	default:
		return NeverAssign;
	}
}

} // namespace recruitment
