package com.synctree.service;

import com.synctree.core.SyncTreeEngine;

import java.util.List;
import java.util.Optional;

/**
 * Repository abstraction for storing and retrieving {@link SyncTreeEngine} instances.
 * Implementations can swap in-memory storage for persistent or distributed backends later.
 */
public interface TreeRepository {

    boolean exists(String treeId);

    void saveIfAbsent(SyncTreeEngine engine, int maxTrees);

    Optional<SyncTreeEngine> findById(String treeId);

    List<SyncTreeEngine> findAll();

    boolean remove(String treeId, SyncTreeEngine expected);
}
