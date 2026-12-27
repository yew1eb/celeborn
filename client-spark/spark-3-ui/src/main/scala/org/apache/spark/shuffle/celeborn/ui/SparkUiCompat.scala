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

package org.apache.spark.shuffle.celeborn.ui

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util

import scala.language.existentials
import scala.xml.Node

import org.apache.spark.SparkConf
import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.SparkUITab

import org.apache.celeborn.common.CelebornConf

/**
 * Cross-minor Spark UI API compatibility helpers. The shaded client for a Spark major version is
 * shared across Spark minor releases whose `UIUtils.headerSparkPage` and `Utils.redact` JVM
 * signatures may differ.
 */
private[celeborn] object SparkUiCompat {

  private val DefaultRedactionRegex = "(?i)secret|password|token|access[.]?key"
  private val SparkRedactionKey = "spark.redaction.regex"
  private val Replacement = "*********(redacted)"

  // MethodHandle lookup resolves only the target method's descriptor via native resolution,
  // unlike Class.getMethod()/getMethods() which eagerly loads parameter types of ALL methods
  // on UIUtils (including JAX-RS types like MultivaluedMap that need not be on the UI classpath).
  private lazy val headerSparkPageHandle: (MethodHandle, Int) = {
    val cls = Class.forName("org.apache.spark.ui.UIUtils")
    val cl = cls.getClassLoader
    val servletTypes = Seq(
      scala.util.Try(Class.forName("jakarta.servlet.http.HttpServletRequest", false, cl)).toOption,
      scala.util.Try(
        Class.forName("javax.servlet.http.HttpServletRequest", false, cl)).toOption).flatten
    val returnTypes = Seq(
      classOf[scala.collection.immutable.Seq[_]],
      classOf[scala.collection.Seq[_]])

    val candidates = for {
      retType <- returnTypes
      servletType <- servletTypes
      arity <- Seq(8, 7)
      paramTypes = buildParamTypes(servletType, arity)
    } yield (retType, paramTypes, arity)

    candidates.view.flatMap { case (retType, params, arity) =>
      scala.util.Try(
        MethodHandles.publicLookup().findStatic(
          cls,
          "headerSparkPage",
          MethodType.methodType(retType, params)))
        .map(mh => (mh, arity))
        .toOption
    }.headOption.getOrElse {
      throw new IllegalStateException(
        "Unsupported Spark version: UIUtils.headerSparkPage with 7 or 8 parameters not found")
    }
  }

  private def buildParamTypes(servletType: Class[_], arity: Int): java.util.List[Class[_]] = {
    val list = new java.util.ArrayList[Class[_]](10)
    list.add(servletType)
    list.add(classOf[String])
    list.add(classOf[scala.Function0[_]])
    list.add(classOf[org.apache.spark.ui.SparkUITab])
    list.add(classOf[scala.Option[_]])
    list.add(java.lang.Boolean.TYPE)
    list.add(java.lang.Boolean.TYPE)
    if (arity == 8) list.add(java.lang.Boolean.TYPE)
    list
  }

  def headerSparkPage(
      request: HttpServletRequest,
      title: String,
      content: => Seq[Node],
      activeTab: SparkUITab): Seq[Node] = {
    val (handle, arity) = headerSparkPageHandle
    val fn: scala.Function0[Seq[Node]] = () => content
    val baseArgs = Seq[AnyRef](
      request,
      title,
      fn,
      activeTab,
      scala.Option.empty[String],
      java.lang.Boolean.FALSE,
      java.lang.Boolean.FALSE)
    val args = if (arity == 8) baseArgs :+ java.lang.Boolean.FALSE else baseArgs
    handle.invokeWithArguments(util.Arrays.asList(args: _*)).asInstanceOf[Seq[Node]]
  }

  /**
   * Redacts sensitive configuration entries using Spark's stable `redact(Option[Regex], Seq)`
   * overload plus Celeborn's own redaction pattern and extra private-key/credential patterns.
   */
  def redactProperties(
      conf: SparkConf,
      kvs: scala.collection.Seq[(String, String)]): Seq[(String, String)] = {
    val sparkPattern = Option(conf.get(SparkRedactionKey, DefaultRedactionRegex)).map(_.r)
    val sparkRedacted: Seq[(String, String)] =
      org.apache.spark.util.Utils.redact(sparkPattern, kvs).toList
    val extraPattern = "(?i)private[_]?key|credential|access[_]key".r
    redactWithRegex(celebornRedactionRegex, sparkRedacted).map { case (k, v) =>
      if (extraPattern.findFirstIn(k).isDefined || extraPattern.findFirstIn(v).isDefined) {
        (k, Replacement)
      } else {
        (k, v)
      }
    }.toList
  }

  private def redactWithRegex(
      regex: scala.util.matching.Regex,
      kvs: scala.collection.Seq[(String, String)]): Seq[(String, String)] = {
    kvs.map { case (k, v) =>
      if (regex.findFirstIn(k).isDefined || regex.findFirstIn(v).isDefined) {
        (k, Replacement)
      } else {
        (k, v)
      }
    }.toList
  }

  private lazy val celebornRedactionRegex: scala.util.matching.Regex =
    scala.util.Try(new org.apache.celeborn.common.CelebornConf().secretRedactionPattern).toOption
      .getOrElse(DefaultRedactionRegex.r)

  def redactionReplacement: String = Replacement

  private val safePathRegex = "[A-Za-z0-9/_.~%-]*".r

  /**
   * Sanitized UI root prefix so links later passed to Spark's `PagedTable` (which renders href
   * strings via XML `Unparsed`) cannot inject quotes or markup through `X-Forwarded-Context`.
   */
  def safeUiRoot(request: HttpServletRequest): String = {
    val raw = sys.props.get("spark.ui.proxyBase")
      .orElse(sys.env.get("APPLICATION_WEB_PROXY_BASE"))
      .orElse(Option(request.getHeader("X-Forwarded-Context")))
      .getOrElse("")
    if (raw.nonEmpty && raw.startsWith("/") && safePathRegex.pattern.matcher(raw).matches()) raw
    else ""
  }

  /**
   * Build a [[CelebornConf]] from `spark.celeborn.*` keys of a SparkConf by stripping the `spark.`
   * prefix. Avoids `SparkUtils.fromSparkConf` whose class init drags in spark-sql's UnsafeRowSerializer
   * (spark-sql is test-scoped for spark-3-ui and may be absent in RDD-only or History Server apps).
   */
  def celebornConf(conf: SparkConf): CelebornConf = {
    val celebornConf = new CelebornConf()
    conf.getAll.foreach { case (key, value) =>
      if (key.startsWith("spark.celeborn.")) {
        celebornConf.set(key.substring("spark.".length), value)
      }
    }
    celebornConf
  }

  def safeBaseUri(request: HttpServletRequest, basePath: String, suffix: String): String = {
    val cleanBasePath =
      if (basePath != null && safePathRegex.pattern.matcher(basePath).matches()) basePath else ""
    safeUiRoot(request) + cleanBasePath + suffix
  }
}
