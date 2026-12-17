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

import static com.bakdata.kafka.AbstractLargeMessageConfig.PREFIX;
import static com.bakdata.kafka.AbstractLargeMessageConfig.isEmpty;

import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;

/**
 * This class provides default configuration options for Azure Blob Storage backed data. It offers configuration of the
 * following properties:
 * <ul>
 *     <li> Connection string
 *     <li> Endpoint, used with the Azure credential chain when no connection string is set
 * </ul>
 */
public class AzureBlobStorageConfig extends AbstractConfig implements BlobStorageConfig {
    public static final String AZURE_PREFIX = PREFIX + AzureBlobStorageClient.SCHEME + ".";
    public static final String AZURE_CONNECTION_STRING_CONFIG = AZURE_PREFIX + "connection.string";
    public static final String AZURE_CONNECTION_STRING_DOC = "Azure connection string for connection to blob storage. "
            + "Leave empty and set " + AZURE_PREFIX + "endpoint if the Azure credential provider chain should be used.";
    public static final String AZURE_CONNECTION_STRING_DEFAULT = "";
    public static final String AZURE_ENDPOINT_CONFIG = AZURE_PREFIX + "endpoint";
    public static final String AZURE_ENDPOINT_DOC = "Azure Blob Storage endpoint, e.g. "
            + "https://<account>.blob.core.windows.net. Used together with the Azure credential provider chain "
            + "(DefaultAzureCredential: workload identity, managed identity, environment, Azure CLI) when no "
            + "connection string is set. Ignored if a connection string is set.";
    public static final String AZURE_ENDPOINT_DEFAULT = "";

    private static final ConfigDef config = baseConfigDef();

    /**
     * Create a new configuration from the given properties
     *
     * @param originals properties for configuring this config
     */
    public AzureBlobStorageConfig(final Map<?, ?> originals) {
        super(config, originals);
    }

    protected static ConfigDef baseConfigDef() {
        return new ConfigDef()
                .define(AZURE_CONNECTION_STRING_CONFIG, Type.PASSWORD, AZURE_CONNECTION_STRING_DEFAULT, Importance.LOW,
                        AZURE_CONNECTION_STRING_DOC)
                .define(AZURE_ENDPOINT_CONFIG, Type.STRING, AZURE_ENDPOINT_DEFAULT, Importance.LOW,
                        AZURE_ENDPOINT_DOC)
                ;
    }

    @Override
    public BlobStorageClient createBlobStorageClient() {
        return new AzureBlobStorageClient(this.createBlobServiceClient());
    }

    BlobServiceClient createBlobServiceClient() {
        final BlobServiceClientBuilder clientBuilder = new BlobServiceClientBuilder();
        final Optional<String> connectionString = this.getAzureConnectionString();
        if (connectionString.isPresent()) {
            clientBuilder.connectionString(connectionString.get());
        } else {
            this.getAzureEndpoint().ifPresent(endpoint -> clientBuilder
                    .endpoint(endpoint)
                    .credential(new DefaultAzureCredentialBuilder().build()));
        }
        return clientBuilder.buildClient();
    }

    private Optional<String> getAzureEndpoint() {
        final String endpoint = this.getString(AZURE_ENDPOINT_CONFIG);
        return isEmpty(endpoint) ? Optional.empty() : Optional.of(endpoint);
    }

    private Optional<String> getAzureConnectionString() {
        final String connectionString = this.getPassword(AZURE_CONNECTION_STRING_CONFIG).value();
        return isEmpty(connectionString) ? Optional.empty() : Optional.of(connectionString);
    }
}
