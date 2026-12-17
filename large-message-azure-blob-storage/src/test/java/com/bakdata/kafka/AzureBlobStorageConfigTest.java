/*
 * MIT License
 *
 * Copyright (c) 2026 bakdata
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package com.bakdata.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.azure.storage.blob.BlobServiceClient;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AzureBlobStorageConfigTest {
    // Well-known Azurite development account; not a secret.
    private static final String AZURITE_CONNECTION_STRING = "DefaultEndpointsProtocol=http;"
            + "AccountName=devstoreaccount1;"
            + "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
            + "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;";

    @Test
    void shouldUseEndpointWhenNoConnectionStringIsSet() {
        final AzureBlobStorageConfig config = new AzureBlobStorageConfig(Map.of(
                AzureBlobStorageConfig.AZURE_ENDPOINT_CONFIG, "https://myaccount.blob.core.windows.net"));

        final BlobServiceClient client = config.createBlobServiceClient();

        assertThat(client.getAccountUrl()).isEqualTo("https://myaccount.blob.core.windows.net");
        assertThat(client.getAccountName()).isEqualTo("myaccount");
    }

    @Test
    void shouldPreferConnectionStringOverEndpoint() {
        final AzureBlobStorageConfig config = new AzureBlobStorageConfig(Map.of(
                AzureBlobStorageConfig.AZURE_CONNECTION_STRING_CONFIG, AZURITE_CONNECTION_STRING,
                AzureBlobStorageConfig.AZURE_ENDPOINT_CONFIG, "https://myaccount.blob.core.windows.net"));

        final BlobServiceClient client = config.createBlobServiceClient();

        assertThat(client.getAccountUrl()).isEqualTo("http://127.0.0.1:10000/devstoreaccount1");
        assertThat(client.getAccountName()).isEqualTo("devstoreaccount1");
    }
}
