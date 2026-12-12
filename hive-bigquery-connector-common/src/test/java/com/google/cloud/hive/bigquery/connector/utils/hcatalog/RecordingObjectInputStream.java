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
package com.google.cloud.hive.bigquery.connector.utils.hcatalog;

import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deserializes anything, and records the name of every class it resolves. Used to derive and check
 * the allowlist in {@link HCatalogObjectInputStream}.
 */
public class RecordingObjectInputStream extends ObjectInputStream {

  private final Set<String> resolvedClasses = new TreeSet<>();

  public RecordingObjectInputStream(InputStream in) throws IOException {
    super(in);
  }

  @Override
  protected Class<?> resolveClass(ObjectStreamClass desc)
      throws IOException, ClassNotFoundException {
    resolvedClasses.add(desc.getName());
    return super.resolveClass(desc);
  }

  public Set<String> getResolvedClasses() {
    return resolvedClasses;
  }
}
