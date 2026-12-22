package com.synctree.service;

import com.synctree.core.SyncTreeEngine;
import com.synctree.exception.StructuralConflictException;
import com.synctree.exception.TreeAlreadyExistsException;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link TreeRepository} backed by {@link ConcurrentHashMap}.
 * Lookups are completely lock-free; capacity-checked insertions are serialized briefly.
 */
@Repository
public class InMemoryTreeRepository implements TreeRepository {

    private final ConcurrentHashMap<String, SyncTreeEngine> trees = new ConcurrentHashMap<>();
    private final Object insertGuard = new Object();

    @Override
    public boolean exists(String treeId) {
        return trees.containsKey(treeId);
    }

    @Override
    public void saveIfAbsent(SyncTreeEngine engine, int maxTrees) {
        synchronized (insertGuard) {
            if (trees.containsKey(engine.getTreeId())) {
                throw new TreeAlreadyExistsException(engine.getTreeId());
            }
            if (maxTrees > 0 && trees.size() >= maxTrees) {
                throw new StructuralConflictException(
                        "MAX_TREES_REACHED",
                        "Maximum number of managed trees (" + maxTrees + ") reached."
                );
            }
            trees.put(engine.getTreeId(), engine);
        }
    }

    @Override
    public Optional<SyncTreeEngine> findById(String treeId) {
        return Optional.ofNullable(trees.get(treeId));
    }

    @Override
    public List<SyncTreeEngine> findAll() {
        List<SyncTreeEngine> snapshot = new ArrayList<>(trees.values());
        snapshot.sort(Comparator.comparing(SyncTreeEngine::getTreeId));
        return List.copyOf(snapshot);
    }

    @Override
    public boolean remove(String treeId, SyncTreeEngine expected) {
        return trees.remove(treeId, expected);
    }
}
