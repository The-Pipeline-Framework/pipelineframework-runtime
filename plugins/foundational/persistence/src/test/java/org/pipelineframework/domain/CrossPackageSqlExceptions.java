/*
 * Copyright (c) 2023-2026 Mariano Barcia
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.pipelineframework.domain;

/**
 * Cross-package test exception hierarchy whose public base declares {@code getSqlState()} / {@code getCode()}
 * while concrete subclasses remain package-private in {@code org.pipelineframework.domain}.
 */
public final class CrossPackageSqlExceptions {

    private CrossPackageSqlExceptions() {
    }

    public abstract static class PublicSqlStateException extends RuntimeException {
        protected PublicSqlStateException(String message) {
            super(message);
        }

        public abstract String getSqlState();
    }

    public abstract static class PublicCodeException extends RuntimeException {
        protected PublicCodeException(String message) {
            super(message);
        }

        public abstract String getCode();
    }

    private static final class PackagePrivateSqlStateException extends PublicSqlStateException {
        private final String sqlState;

        private PackagePrivateSqlStateException(String message, String sqlState) {
            super(message);
            this.sqlState = sqlState;
        }

        @Override
        public String getSqlState() {
            return sqlState;
        }
    }

    private static final class PackagePrivateCodeException extends PublicCodeException {
        private final String code;

        private PackagePrivateCodeException(String message, String code) {
            super(message);
            this.code = code;
        }

        @Override
        public String getCode() {
            return code;
        }
    }

    public static RuntimeException nonPublicSqlStateException(String message, String sqlState) {
        return new PackagePrivateSqlStateException(message, sqlState);
    }

    public static RuntimeException nonPublicCodeException(String message, String code) {
        return new PackagePrivateCodeException(message, code);
    }
}
