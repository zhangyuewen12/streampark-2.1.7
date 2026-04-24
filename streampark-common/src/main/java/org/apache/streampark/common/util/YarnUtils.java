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

package org.apache.streampark.common.util;

import org.apache.streampark.common.conf.CommonConfig;
import org.apache.streampark.common.conf.InternalConfigHolder;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.ApplicationReport;
import org.apache.hadoop.yarn.api.records.YarnApplicationState;
import org.apache.hadoop.yarn.conf.HAUtil;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.util.ConverterUtils;
import org.apache.hadoop.yarn.util.RMHAUtils;
import org.apache.http.client.config.RequestConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.PrivilegedExceptionAction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.locks.LockSupport;

public final class YarnUtils {

  private static final Logger LOG = LoggerFactory.getLogger(YarnUtils.class);
  private static final String LOG_PREFIX = "[StreamPark] ";
  private static final Duration RETRY_INTERVAL = Duration.ofSeconds(5);
  private static final int RETRY_TIMES = 5;

  private static volatile String rmHttpURL;

  private YarnUtils() {}

  /** hadoop.http.authentication.type get yarn http authentication mode. ex: simple, kerberos */
  public static boolean hasYarnHttpKerberosAuth() {
    String yarnHttpAuth = InternalConfigHolder.get(CommonConfig.STREAMPARK_YARN_AUTH());
    return "kerberos".equalsIgnoreCase(yarnHttpAuth);
  }

  public static boolean hasYarnHttpSimpleAuth() {
    String yarnHttpAuth = InternalConfigHolder.get(CommonConfig.STREAMPARK_YARN_AUTH());
    return "simple".equalsIgnoreCase(yarnHttpAuth);
  }

  public static List<ApplicationId> getAppId(String appName) {
    EnumSet<YarnApplicationState> appStates =
        EnumSet.of(
            YarnApplicationState.RUNNING,
            YarnApplicationState.ACCEPTED,
            YarnApplicationState.SUBMITTED);
    List<ApplicationId> appIds = new ArrayList<>();
    try {
      List<ApplicationReport> reports = HadoopUtils.yarnClient().getApplications(appStates);
      if (reports != null) {
        for (ApplicationReport report : reports) {
          if (appName.equals(report.getName())) {
            appIds.add(report.getApplicationId());
          }
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
    }
    return appIds;
  }

  /** get yarn application state */
  public static YarnApplicationState getState(String appId) {
    ApplicationId applicationId = ConverterUtils.toApplicationId(appId);
    try {
      ApplicationReport applicationReport =
          HadoopUtils.yarnClient().getApplicationReport(applicationId);
      return applicationReport.getYarnApplicationState();
    } catch (Exception e) {
      e.printStackTrace();
      return null;
    }
  }

  /** Determine if the task named appName is running in yarn. */
  public static boolean isContains(String appName) {
    try {
      List<ApplicationReport> runningApps =
          HadoopUtils.yarnClient().getApplications(EnumSet.of(YarnApplicationState.RUNNING));
      if (runningApps != null) {
        for (ApplicationReport app : runningApps) {
          if (appName.equals(app.getName())) {
            return true;
          }
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
    }
    return false;
  }

  public static String getRMWebAppProxyURL() {
    String proxyYarnUrl = InternalConfigHolder.get(CommonConfig.STREAMPARK_PROXY_YARN_URL());
    return StringUtils.isNotBlank(proxyYarnUrl) ? proxyYarnUrl : getRMWebAppURL();
  }

  public static String getRMWebAppURL() {
    return getRMWebAppURL(false);
  }

  public static String getRMWebAppURL(boolean getLatest) {
    if (!getLatest && rmHttpURL != null) {
      return rmHttpURL;
    }

    synchronized (YarnUtils.class) {
      if (!getLatest && rmHttpURL != null) {
        return rmHttpURL;
      }

      Configuration conf = HadoopUtils.hadoopConf();
      final String webConfKey;
      final int defaultPort;
      final String protocol;
      if (YarnConfiguration.useHttps(conf)) {
        webConfKey = YarnConfiguration.RM_WEBAPP_HTTPS_ADDRESS;
        defaultPort = YarnConfiguration.DEFAULT_RM_WEBAPP_HTTPS_PORT;
        protocol = "https://";
      } else {
        webConfKey = YarnConfiguration.RM_WEBAPP_ADDRESS;
        defaultPort = YarnConfiguration.DEFAULT_RM_WEBAPP_PORT;
        protocol = "http://";
      }

      try {
        String proxyAddress = conf.get("yarn.web-proxy.address", null);
        rmHttpURL =
            protocol
                + (proxyAddress != null
                    ? proxyAddress
                    : resolveRmWebAddress(conf, webConfKey, defaultPort, protocol));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }

      logInfo("yarn resourceManager webapp url:" + rmHttpURL);
      return rmHttpURL;
    }
  }

  public static String restRequest(String url) throws IOException {
    return restRequest(url, 5000);
  }

  public static String restRequest(String url, int timeout) throws IOException {
    if (url == null) {
      return null;
    }

    if (url.matches("^http(|s)://.*")) {
      try {
        return request(url, timeout);
      } catch (Exception e) {
        if (hasYarnHttpKerberosAuth()) {
          throw new ConnectException(
              "yarnUtils authRestRequest error, url: " + url + ", detail: " + e);
        } else {
          throw new ConnectException("yarnUtils restRequest error, url: " + url + ", detail: " + e);
        }
      }
    }

    try {
      return request(getRMWebAppURL() + "/" + url, timeout);
    } catch (Exception ignored) {
      Exception last = null;
      String retryUrl = getRMWebAppURL(true) + "/" + url;
      for (int i = 0; i <= RETRY_TIMES; i++) {
        try {
          return request(retryUrl, timeout);
        } catch (Exception e) {
          last = e;
          if (i < RETRY_TIMES) {
            logWarn("retry failed, execution caused by: ", e);
            logWarn(
                (RETRY_TIMES - i)
                    + " times retry remaining, the next attempt will be in "
                    + RETRY_INTERVAL.toMillis()
                    + " ms");
            LockSupport.parkNanos(RETRY_INTERVAL.toNanos());
          }
        }
      }
      throw new ConnectException("yarnUtils restRequest retry 5 times all failed. detail: " + last);
    }
  }

  private static String resolveRmWebAddress(
      Configuration conf, String webConfKey, int defaultPort, String protocol) throws IOException {
    String addrKey =
        !HAUtil.isHAEnabled(conf)
            ? webConfKey
            : getAddressConfKey(conf, webConfKey, defaultPort, protocol);
    InetSocketAddress socketAddr =
        conf.getSocketAddr(addrKey, "0.0.0.0:" + defaultPort, defaultPort);
    InetSocketAddress address = NetUtils.getConnectAddress(socketAddr);
    InetAddress resolved = address.getAddress();

    final String hostName;
    if (resolved != null && !resolved.isAnyLocalAddress() && !resolved.isLoopbackAddress()) {
      hostName = address.getHostName();
    } else {
      try {
        hostName = InetAddress.getLocalHost().getCanonicalHostName();
      } catch (Exception ignored) {
        return address.getHostName() + ":" + address.getPort();
      }
    }
    return hostName + ":" + address.getPort();
  }

  private static String getAddressConfKey(
      Configuration conf, String webConfKey, int defaultPort, String protocol) throws IOException {
    YarnConfiguration yarnConf = new YarnConfiguration(conf);
    String activeRMId = findActiveRMId(conf, yarnConf, webConfKey, defaultPort, protocol);
    logInfo("current activeRMHAId: " + activeRMId);
    String activeRMKey = HAUtil.addSuffix(webConfKey, activeRMId);
    String hostRMKey = HAUtil.addSuffix(YarnConfiguration.RM_HOSTNAME, activeRMId);
    if (HAUtil.getConfValueForRMInstance(activeRMKey, yarnConf) == null
        && HAUtil.getConfValueForRMInstance(hostRMKey, yarnConf) != null) {
      logInfo("Find rm web address by : " + hostRMKey);
      return hostRMKey;
    }
    logInfo("Find rm web address by : " + activeRMKey);
    return activeRMKey;
  }

  private static String findActiveRMId(
      Configuration conf,
      YarnConfiguration yarnConf,
      String webConfKey,
      int defaultPort,
      String protocol)
      throws IOException {
    String rmId = RMHAUtils.findActiveRMHAId(yarnConf);
    if (rmId != null) {
      logInfo("findActiveRMHAId successful");
      return rmId;
    }

    logWarn(
        "findActiveRMHAId is null, config yarn.acl.enable:"
            + yarnConf.get("yarn.acl.enable")
            + ",now http try it.");

    int rpcTimeoutForChecks =
        yarnConf.getInt(
            CommonConfigurationKeys.HA_FC_CLI_CHECK_TIMEOUT_KEY,
            CommonConfigurationKeys.HA_FC_CLI_CHECK_TIMEOUT_DEFAULT);

    for (String id : HAUtil.getRMHAIds(conf)) {
      String configured = conf.get(HAUtil.addSuffix(webConfKey, id));
      String url;
      if (configured != null) {
        url = protocol + configured;
      } else {
        String hostname = conf.get(HAUtil.addSuffix("yarn.resourcemanager.hostname", id));
        url = protocol + hostname + ":" + defaultPort;
      }
      if (HttpClientUtils.tryCheckUrl(url, rpcTimeoutForChecks)) {
        return id;
      }
    }

    throw new IOException("[StreamPark] YarnUtils.getRMWebAppURL: can not found yarn active node");
  }

  private static String request(String reqUrl, int timeout) throws Exception {
    RequestConfig config = RequestConfig.custom().setConnectTimeout(timeout).build();
    if (hasYarnHttpKerberosAuth()) {
      return HadoopUtils.getUgi()
          .doAs(
              (PrivilegedExceptionAction<String>)
                  () -> HttpClientUtils.httpAuthGetRequest(reqUrl, config));
    }

    String url =
        hasYarnHttpSimpleAuth()
            ? reqUrl + "?user.name=" + HadoopConfigUtils.hadoopUserName()
            : reqUrl;
    return HttpClientUtils.httpGetRequest(url, config);
  }

  private static void logInfo(String message) {
    if (LOG.isInfoEnabled()) {
      LOG.info(LOG_PREFIX + message);
    }
  }

  private static void logWarn(String message) {
    if (LOG.isWarnEnabled()) {
      LOG.warn(LOG_PREFIX + message);
    }
  }

  private static void logWarn(String message, Throwable throwable) {
    if (LOG.isWarnEnabled()) {
      LOG.warn(LOG_PREFIX + message, throwable);
    }
  }
}
