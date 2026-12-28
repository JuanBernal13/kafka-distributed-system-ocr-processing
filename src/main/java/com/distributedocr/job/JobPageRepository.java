package com.distributedocr.job;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobPageRepository extends JpaRepository<JobPage, UUID> {

    Optional<JobPage> findByJobIdAndPage(UUID jobId, int page);

    List<JobPage> findByJobIdOrderByPageAsc(UUID jobId);

    long countByJobId(UUID jobId);

    @Transactional
    void deleteByJobId(UUID jobId);
}
