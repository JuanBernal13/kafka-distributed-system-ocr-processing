package com.distributedocr.storage;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketAlreadyExistsException;
import software.amazon.awssdk.services.s3.model.BucketAlreadyOwnedByYouException;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.util.UUID;

@Service
public class S3Storage {

    private static final String CONTENT_TYPE = "application/pdf";

    private final S3Client s3;
    private final String bucket;

    public S3Storage(S3Client s3, @Value("${app.s3.bucket}") String bucket) {
        this.s3 = s3;
        this.bucket = bucket;
        ensureBucket();
    }

    public void save(UUID id, byte[] pdf) {
        s3.putObject(PutObjectRequest.builder()
                        .bucket(bucket)
                        .key(key(id))
                        .contentType(CONTENT_TYPE)
                        .build(),
                RequestBody.fromBytes(pdf));
    }

    public byte[] read(UUID id) {
        return s3.getObjectAsBytes(GetObjectRequest.builder()
                        .bucket(bucket)
                        .key(key(id))
                        .build())
                .asByteArray();
    }

    private void ensureBucket() {
        try {
            s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
        } catch (S3Exception e) {
            if (e.statusCode() != 404) {
                throw e;
            }
            try {
                s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
            } catch (BucketAlreadyOwnedByYouException | BucketAlreadyExistsException ignored) {
                // Another instance (API or worker) created it first.
            }
        }
    }

    private static String key(UUID id) {
        return id + ".pdf";
    }
}
