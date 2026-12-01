package com.esamtrade.bucketbase;

import dev.aicodesign.AiDraft;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class S3BucketIntegrityTest {
    @Test
    void sendsContentMd5ForSinglePut() {
        List<PutObjectRequest> requests = new ArrayList<>();
        S3Client client = (S3Client) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{S3Client.class}, (proxy, method, args) -> {
            if (method.getName().equals("putObject")) {
                requests.add((PutObjectRequest) args[0]);
                return PutObjectResponse.builder().build();
            }
            throw new UnsupportedOperationException(method.getName());
        });
        new S3Bucket(client, null, "bucket").putObject(PurePosixPath.from("object"), "hello".getBytes());
        assertEquals("XUFAKrxLKna5cZ2REBfFkg==", requests.getFirst().contentMD5());
    }

    @Test
    void sendsContentMd5ForEachMultipartPart() throws Exception {
        List<UploadPartRequest> requests = new ArrayList<>();
        S3AsyncClient client = (S3AsyncClient) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{S3AsyncClient.class}, (proxy, method, args) -> {
            return switch (method.getName()) {
                case "createMultipartUpload" -> CompletableFuture.completedFuture(CreateMultipartUploadResponse.builder().uploadId("upload").build());
                case "uploadPart" -> {
                    requests.add((UploadPartRequest) args[0]);
                    yield CompletableFuture.completedFuture(UploadPartResponse.builder().eTag("etag").build());
                }
                case "completeMultipartUpload" -> CompletableFuture.completedFuture(CompleteMultipartUploadResponse.builder().build());
                default -> throw new UnsupportedOperationException(method.getName());
            };
        });
        byte[] content = new byte[5 * 1024 * 1024 + 5];
        System.arraycopy("hello".getBytes(), 0, content, content.length - 5, 5);
        new S3Bucket(null, client, "bucket").putObjectStream(PurePosixPath.from("object"), new ByteArrayInputStream(content));
        assertEquals(2, requests.size());
        assertEquals("XUFAKrxLKna5cZ2REBfFkg==", requests.get(1).contentMD5());
        assertEquals("XzY+DlipXwbL6bvGYsXftg==", requests.getFirst().contentMD5());
    }
    @Test
    void propagatesRejectedPartAndAbortsUpload() {
        List<String> operations = new ArrayList<>();
        S3AsyncClient client = (S3AsyncClient) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{S3AsyncClient.class}, (proxy, method, args) -> {
            operations.add(method.getName());
            return switch (method.getName()) {
                case "createMultipartUpload" -> CompletableFuture.completedFuture(CreateMultipartUploadResponse.builder().uploadId("upload").build());
                case "uploadPart" -> CompletableFuture.failedFuture(S3Exception.builder().statusCode(400).message("BadDigest").build());
                case "abortMultipartUpload" -> CompletableFuture.completedFuture(AbortMultipartUploadResponse.builder().build());
                default -> throw new UnsupportedOperationException(method.getName());
            };
        });
        S3Bucket bucket = new S3Bucket(null, client, "bucket");
        assertThrows(java.io.IOException.class, () -> bucket.putObjectStream(PurePosixPath.from("object"), new ByteArrayInputStream("hello".getBytes())));
        assertEquals(List.of("createMultipartUpload", "uploadPart", "abortMultipartUpload"), operations);
    }
}
