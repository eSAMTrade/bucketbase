package com.esamtrade.bucketbase;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.aicodesign.AiDraft;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class S3UploadHttpIntegrityTest {
    @Test
    @AiDraft(author = "GPT-6.2-Sol")
    void bothSdksSendValidMd5OnHttpPutAndMultipartPart() throws Exception {
        AtomicInteger validated = new AtomicInteger();
        AtomicBoolean corrupt = new AtomicBoolean();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> handle(exchange, validated, corrupt));
        server.start();
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        try (S3Bucket v2 = new S3Bucket(endpoint, "key", "secret", "bucket");
             S3BucketSDKv1 v1 = new S3BucketSDKv1(endpoint, "key", "secret", "bucket")) {
            for (IBucket bucket : new IBucket[]{v1, v2}) {
                bucket.putObject(PurePosixPath.from("single"), "hello".getBytes(StandardCharsets.UTF_8));
                bucket.putObjectStream(PurePosixPath.from("stream"), new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));
            }
            assertEquals(4, validated.get());
            corrupt.set(true);
            for (IBucket bucket : new IBucket[]{v1, v2}) {
                assertThrows(RuntimeException.class, () -> bucket.putObject(PurePosixPath.from("single"), "hello".getBytes(StandardCharsets.UTF_8)));
                assertThrows(IOException.class, () -> bucket.putObjectStream(PurePosixPath.from("stream"), new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8))));
            }
            assertEquals(4, validated.get());
        } finally {
            server.stop(0);
        }
    }

    @AiDraft(author = "GPT-6.2-Sol")
    private static void handle(HttpExchange exchange, AtomicInteger validated, AtomicBoolean corrupt) throws IOException {
        String method = exchange.getRequestMethod();
        String query = exchange.getRequestURI().getRawQuery();
        byte[] body = exchange.getRequestBody().readAllBytes();
        String response = "";
        int status = 200;
        try {
            if (method.equals("PUT")) {
                if (exchange.getRequestHeaders().getFirst("X-Amz-Decoded-Content-Length") != null) {
                    body = decodeAwsChunks(body);
                }
                if (corrupt.get() && body.length > 0) body[0] ^= 1;
                String expected = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(body));
                if (!expected.equals(exchange.getRequestHeaders().getFirst("Content-MD5"))) {
                    status = 400;
                    response = "<Error><Code>BadDigest</Code><Message>MD5 mismatch</Message></Error>";
                } else {
                    validated.incrementAndGet();
                    exchange.getResponseHeaders().add("ETag", "\"5d41402abc4b2a76b9719d911017c592\"");
                }
            } else if (method.equals("POST") && query != null && query.contains("uploads")) {
                response = "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>stream</Key><UploadId>upload</UploadId></InitiateMultipartUploadResult>";
            } else if (method.equals("POST")) {
                response = "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>stream</Key><ETag>etag</ETag></CompleteMultipartUploadResult>";
            }
        } catch (Exception e) {
            throw new IOException(e);
        }
        byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
    @AiDraft(author = "GPT-6.2-Sol")
    private static byte[] decodeAwsChunks(byte[] body) throws IOException {
        ByteArrayInputStream input = new ByteArrayInputStream(body);
        java.io.ByteArrayOutputStream output = new java.io.ByteArrayOutputStream();
        while (true) {
            StringBuilder line = new StringBuilder();
            int character;
            while ((character = input.read()) != -1 && character != '\n') {
                if (character != '\r') line.append((char) character);
            }
            String size = line.toString().split(";", 2)[0];
            int length = Integer.parseInt(size, 16);
            if (length == 0) return output.toByteArray();
            output.write(input.readNBytes(length));
            input.readNBytes(2);
        }
    }

}
