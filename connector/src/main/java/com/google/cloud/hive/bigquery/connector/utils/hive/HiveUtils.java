/*
 * Copyright 2022 Google Inc. All Rights Reserved.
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
package com.google.cloud.hive.bigquery.connector.utils.hive;

import java.util.Objects;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapred.TaskAttemptID;
import org.apache.hadoop.mapreduce.JobID;

/**
 * Helper class that looks up details about a task ID and Tez Vertex ID. This is useful to create
 * temporary files uniquely named after the individual tasks.
 */
public class HiveUtils {

  /**
   * Returns the ID of the Hive query as set by Hive in the configuration, rejecting path traversal
   * or URI delimiter characters.
   */
  public static String getQueryId(Configuration conf) {
    String queryId = HiveConf.getVar(conf, HiveConf.ConfVars.HIVEQUERYID);
    if (queryId != null && !queryId.isEmpty()) {
      validateSafeIdentifier(queryId, "query ID");
    }
    return queryId;
  }

  /** Rejects path separators, URI delimiters, and relative path components in an identifier. */
  public static void validateSafeIdentifier(String value, String name) {
    if (".".equals(value)
        || value.contains("..")
        || value.indexOf('/') >= 0
        || value.indexOf('\\') >= 0
        || value.indexOf(':') >= 0
        || value.indexOf('#') >= 0
        || value.indexOf('?') >= 0
        || value.indexOf('\0') >= 0) {
      throw new IllegalArgumentException(String.format("Invalid %s: %s", name, value));
    }
  }

  /**
   * Returns true if this configuration is for a MapReduce job rather than a fetch task (which has
   * no serialized query plan).
   */
  public static boolean isMRJob(JobConf job) {
    if (job == null) {
      return false;
    }
    String plan = HiveConf.getVar(job, HiveConf.ConfVars.PLAN);
    return plan != null && !plan.isEmpty();
  }

  public static String getDbTableName(org.apache.hadoop.hive.metastore.api.Table table) {
    return table.getDbName() + "." + table.getTableName();
  }

  public static boolean enableCommitterInTez(Configuration conf) {
    String tezCommitter = conf.get("hive.tez.mapreduce.output.committer.class");
    return (tezCommitter != null
        && tezCommitter.equals("org.apache.tez.mapreduce.committer.MROutputCommitter"));
  }

  public static TaskAttemptID taskAttemptIDWrapper(JobConf jobConf) {
    return new TaskAttemptIDWrapper(
        TaskAttemptID.forName(jobConf.get("mapred.task.id")), jobConf.get("hive.tez.vertex.index"));
  }

  private static JobID getJobIDWithVertexAppended(JobID jobID, String vertexId) {
    if (vertexId != null && !vertexId.isEmpty()) {
      validateSafeIdentifier(vertexId, "Tez vertex index");
      return new JobID(jobID.getJtIdentifier() + vertexId, jobID.getId());
    } else {
      return jobID;
    }
  }

  private static class TaskAttemptIDWrapper extends TaskAttemptID {

    TaskAttemptIDWrapper(TaskAttemptID taskAttemptID, String vertexId) {
      super(
          getJobIDWithVertexAppended(taskAttemptID.getJobID(), vertexId).getJtIdentifier(),
          taskAttemptID.getJobID().getId(),
          taskAttemptID.getTaskType(),
          taskAttemptID.getTaskID().getId(),
          taskAttemptID.getId());
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof TaskAttemptIDWrapper)) {
        return false;
      }
      TaskAttemptIDWrapper other = (TaskAttemptIDWrapper) obj;
      return (getId() == other.getId()
          && getTaskID().getId() == other.getTaskID().getId()
          && Objects.equals(getJobID(), other.getJobID()));
    }

    @Override
    public int hashCode() {
      return Objects.hash(getId(), getTaskID().getId(), getJobID());
    }
  }
}
