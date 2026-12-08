/*
 * Copyright 2026 Google Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.hive.bigquery.connector.integration;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.hadoop.util.AccessTokenProvider;
import java.io.IOException;
import java.util.Date;
import org.apache.hadoop.conf.Configuration;

/**
 * Test-only GCS Connector AccessTokenProvider backed by google-auth-library ADC. Needed when
 * running local integration tests with an {@code impersonated_service_account} ADC file, which
 * gcs-connector 2.2.x's legacy GoogleCredential loader does not recognize.
 */
public class GoogleCredentialsAccessTokenProvider implements AccessTokenProvider {

  private Configuration conf;
  private volatile AccessToken accessToken = new AccessToken("", -1L);

  @Override
  public AccessToken getAccessToken() {
    return accessToken;
  }

  @Override
  public void refresh() throws IOException {
    GoogleCredentials credentials = GoogleCredentials.getApplicationDefault();
    credentials.refreshIfExpired();
    com.google.auth.oauth2.AccessToken token = credentials.getAccessToken();
    Date expiration = token.getExpirationTime();
    long expirationMs = expiration != null ? expiration.getTime() : -1L;
    this.accessToken = new AccessToken(token.getTokenValue(), expirationMs);
  }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
  }

  @Override
  public Configuration getConf() {
    return conf;
  }
}
