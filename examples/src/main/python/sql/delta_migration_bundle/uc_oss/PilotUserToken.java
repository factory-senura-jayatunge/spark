/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.unitycatalog.server.security;

import io.unitycatalog.server.UnityCatalogServer;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Test helper for the pilot, not part of Unity Catalog. Prints a one-hour access token for one
 * user email, signed with the key of the server whose etc/conf is in the current directory, as
 * the server signs the tokens it issues after a login. Without an identity provider this is the
 * only way to act as a non-admin user. It sits in this package because
 * SecurityConfiguration.loadExisting is package-private. It writes no files.
 */
public final class PilotUserToken {
  private PilotUserToken() {}

  public static void main(String[] args) {
    if (args.length != 1) {
      System.err.println("usage: PilotUserToken <user email>");
      System.exit(2);
    }
    Path conf = Path.of("etc", "conf");
    SecurityConfiguration config =
        SecurityConfiguration.loadExisting(
            new ServerProperties(UnityCatalogServer.SERVER_PROPERTIES_FILE), conf);
    SecurityContext context =
        new SecurityContext(conf, config, "server", SecurityContext.Issuers.INTERNAL);
    System.out.println(context.createAccessToken(args[0], Duration.ofHours(1)));
  }
}
