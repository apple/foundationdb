// SPDX-License-Identifier: Apache-2.0
// Included only in VersionedBTree.cpp when REDWOOD_COMPARE is enabled.

Future<RedwoodLeafLayout> redwoodLeafLayout(IKeyValueStore* store) {
	auto* tree = static_cast<KeyValueStoreRedwood*>(store)->m_tree;
	auto* pager = static_cast<DWALPager*>(tree->m_pager);
	auto version = tree->getLastCommittedVersion();
	if (pager->getCommitRecord().empty()) {
		co_return RedwoodLeafLayout();
	}
	VersionedBTree::BTreeCursor cur;
	co_await tree->initBTreeCursor(&cur, version, PagerEventReasons::MetaData);

	// Visit branch links in key order. Copy each leaf link before moving
	// the cursor, without loading the leaf or counting empty separators.
	RedwoodLeafLayout layout;
	std::vector<std::pair<LogicalPageID, bool>> pages;
	auto append = [&](BTreeNodeLinkRef link) {
		ASSERT(!link.empty());
		++layout.leaves;
		for (auto id : link) {
			pages.emplace_back(id, link.size() == 1);
		}
	};
	if (cur.back().btPage()->isLeaf()) {
		if (cur.back().cursor.moveFirst()) {
			append(tree->m_header.root);
		}
	} else {
		cur.back().cursor.moveFirst();
		while (true) {
			if (!cur.back().cursor.valid()) {
				if (cur.inRoot()) {
					break;
				}
				cur.popPath();
				cur.back().cursor.moveNext();
			} else if (!cur.get().value.present()) {
				cur.back().cursor.moveNext();
			} else if (cur.back().btPage()->height == 2) {
				append(cur.get().getChildPage());
				cur.back().cursor.moveNext();
			} else {
				co_await cur.pushPage(cur.back().cursor);
				cur.back().cursor.moveFirst();
			}
		}
	}

	// Resolve all single-page links at the pinned version without yielding
	// during the count. Multi-page links already contain physical IDs, as
	// in DWALPagerSnapshot::getMultiPhysicalPage.
	ASSERT(tree->getLastCommittedVersion() == version);
	ASSERT(pager->getPhysicalPageSize() % 4096 == 0);
	const uint64_t scale = pager->getPhysicalPageSize() / 4096;
	uint64_t next = 0;
	for (auto [id, logical] : pages) {
		auto physical = logical ? pager->getPhysicalPageID(id, version) : id;
		layout.remapped += physical != id;
		uint64_t first = physical * scale;
		layout.runs += layout.blocks == 0 || first != next;
		layout.blocks += scale;
		next = first + scale;
	}
	co_return layout;
}
