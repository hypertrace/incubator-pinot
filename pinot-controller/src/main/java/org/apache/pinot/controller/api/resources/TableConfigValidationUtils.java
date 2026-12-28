/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.controller.api.resources;

import org.apache.pinot.segment.local.function.GroovyFunctionEvaluator;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;


/// Schema validation helpers that must run before a transform can be compiled.
public final class TableConfigValidationUtils {
  private TableConfigValidationUtils() {
  }

  /// Rejects legacy FieldSpec Groovy transforms before schema validation can compile them.
  @SuppressWarnings("deprecation")
  static void validateSchemaGroovy(Schema schema, ControllerConf controllerConf) {
    if (controllerConf.isDisableIngestionGroovy()) {
      String groovyPrefix = GroovyFunctionEvaluator.getGroovyExpressionPrefix() + "(";
      for (FieldSpec fieldSpec : schema.getAllFieldSpecs()) {
        String transformFunction = fieldSpec.getTransformFunction();
        if (transformFunction != null
            && transformFunction.regionMatches(true, 0, groovyPrefix, 0, groovyPrefix.length())) {
          throw new IllegalStateException(
              "Groovy transform functions are disabled for schema. Found '" + transformFunction + "' for column '"
                  + fieldSpec.getName() + "'. Set " + ControllerConf.DISABLE_GROOVY + "=false to enable them");
        }
      }
    }
  }
}
