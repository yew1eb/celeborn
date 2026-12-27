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

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8

import scala.collection.mutable
import scala.util.Try
import scala.xml.Node

import org.apache.spark.shuffle.celeborn.ui.SparkServletBridge.HttpServletRequest
import org.apache.spark.ui.{PagedDataSource, PagedTable}

/**
 * Server-side sorted and paginated Spark `PagedTable` shared by Celeborn UI tables.
 *
 * - Default sort order is explicit and indicated by the header arrow.
 * - First click on an unselected column uses column-appropriate direction (`defaultDesc`).
 * - Optional/blank values always sort last in both ascending and descending directions.
 * - Parameters of other tables on the same page are passed in already normalized so links never
 *   propagate invalid raw values.
 */
abstract private[ui] class CelebornPagedTable[A](
    parent: CelebornUITab,
    request: HttpServletRequest,
    parameterPrefix: String,
    protected val section: String,
    otherTableParameters: Seq[(String, String)],
    defaultSortColumn: Option[String] = None,
    defaultDescending: Boolean = true,
    defaultOpen: Boolean = false)
  extends PagedTable[A] {

  // (column name, ordering, default descending on first click)
  protected def columns: Seq[(String, Ordering[A], Boolean)]
  protected def visibleRows: Seq[A]
  protected def filterParameters: Seq[(String, String)] = Seq.empty

  protected val base =
    SparkUiCompat.safeBaseUri(request, parent.basePath, s"/${parent.prefix}/")
  private val requestedPage = positiveParameter(pageNumberFormField)
  private val requestedSize = positiveParameter(pageSizeFormField)
  protected val pageSize = requestedSize.fold(25)(_.min(200))
  private lazy val explicitSortColumn =
    Option(request.getParameter(s"$parameterPrefix.sort")).filter(name =>
      columns.exists(_._1 == name))
  private lazy val sortColumn =
    explicitSortColumn.orElse(defaultSortColumn.filter(name =>
      columns.exists(_._1 == name)))
  private lazy val descending =
    if (explicitSortColumn.isDefined) {
      Option(request.getParameter(s"$parameterPrefix.desc")).contains("true")
    } else {
      defaultDescending
    }
  private def hasExplicitTableParams: Boolean =
    requestedPage.isDefined || requestedSize.isDefined || explicitSortColumn.isDefined

  private lazy val sortedRows =
    columns.find(c => sortColumn.contains(c._1)).fold(visibleRows) {
      case (_, ordering, _) => visibleRows.sorted(if (descending) ordering.reverse else ordering)
    }

  override val dataSource: PagedDataSource[A] = new PagedDataSource[A](pageSize) {
    override protected def dataSize: Int = sortedRows.size
    override protected def sliceData(from: Int, to: Int): Seq[A] = sortedRows.slice(from, to)
  }

  override def tableId: String = s"$parameterPrefix-table"
  override def pageSizeFormField: String = s"$parameterPrefix.pageSize"
  override def pageNumberFormField: String = s"$parameterPrefix.page"

  override def tableCssClass: String =
    "table table-bordered table-sm table-striped table-head-clickable table-cell-width-limited"

  override def headers: Seq[Node] = {
    <thead>
      <tr>{
      columns.map { case (name, _, defaultDesc) =>
        val selected = sortColumn.contains(name)
        val nextDesc = if (selected) !descending else defaultDesc
        val href = path(filterParameters ++ Seq(
          s"$parameterPrefix.sort" -> name,
          s"$parameterPrefix.desc" -> nextDesc.toString,
          pageSizeFormField -> pageSize.toString))
        val arrow = if (!selected) "" else if (descending) " ▾" else " ▴"
        <th><a href={href}>{name + arrow}</a></th>
      }
    }</tr>
    </thead>
  }

  override def pageLink(number: Int): String =
    path(filterParameters ++ sortParameters ++ Seq(
      pageNumberFormField -> number.toString,
      pageSizeFormField -> pageSize.toString))

  override def goButtonFormPath: String = path(filterParameters ++ sortParameters)

  final protected def renderSection(
      title: String,
      forceOpen: Boolean = false,
      titleSuffix: Seq[Node] = Seq.empty,
      note: Seq[Any] = Seq.empty)(content: => Seq[Node]): Seq[Node] = {
    val sectionOpen = defaultOpen || forceOpen || hasExplicitTableParams
    val force = forceOpen || hasExplicitTableParams
    CelebornUiCollapsible.render(
      sectionId = section,
      title = title,
      open = sectionOpen,
      forceOpen = force,
      titleSuffix = titleSuffix,
      note = note)(content)
  }

  final protected def renderPage(): Seq[Node] = {
    val lastPage = (sortedRows.size - 1) / pageSize + 1
    table(requestedPage.fold(1)(_.min(lastPage)))
  }

  final protected def column[B](
      name: String,
      defaultDesc: Boolean = false)(key: A => B)(implicit
      ord: Ordering[B]): (String, Ordering[A], Boolean) =
    (name, Ordering.by(key)(ord), defaultDesc)

  final protected def optColumn[B](
      name: String,
      defaultDesc: Boolean = false)(key: A => Option[B])(implicit
      ord: Ordering[B]): (String, Ordering[A], Boolean) =
    (name, CelebornPagedTable.noneLastKeyOrdering(key)(ord), defaultDesc)

  final protected def sortParameters: Seq[(String, String)] = sortColumn.toSeq.flatMap(name =>
    Seq(s"$parameterPrefix.sort" -> name, s"$parameterPrefix.desc" -> descending.toString))

  final protected def countSummary(
      retainedCount: Int,
      filteredCount: Int,
      filtered: Boolean): String =
    if (filtered) s"Showing $filteredCount of $retainedCount retained records."
    else s"Retained $retainedCount records."

  final protected def tableWithWrapper(): Seq[Node] =
    Seq(<div class="table-responsive">{renderPage()}</div>)

  private def positiveParameter(name: String): Option[Int] =
    Option(request.getParameter(name)).flatMap(value => Try(value.toInt).toOption).filter(_ > 0)

  private def path(parameters: Seq[(String, String)]): String = {
    // Last value wins per parameter name; never emit duplicate query keys.
    val merged = mutable.LinkedHashMap.empty[String, String]
    (otherTableParameters ++ parameters).foreach { case (k, v) => merged.put(k, v) }
    val query = merged.map { case (name, value) =>
      s"$name=${URLEncoder.encode(value, UTF_8.name())}"
    }.mkString("&")
    val suffix = if (query.nonEmpty) s"?$query" else ""
    s"$base$suffix#$section"
  }
}

private[ui] object CelebornPagedTable {
  def requestParameters(
      request: HttpServletRequest,
      parameterPrefix: String): Seq[(String, String)] = {
    Seq("page", "pageSize", "sort", "desc").flatMap { field =>
      val name = s"$parameterPrefix.$field"
      Option(request.getParameter(name)).map(name -> _)
    }
  }

  /** Normalized page/sort params for one paged table, suitable for cross-table URL preservation. */
  def normalizedTableParameters(
      request: HttpServletRequest,
      parameterPrefix: String,
      validSortColumns: Seq[String]): Seq[(String, String)] = {
    val pageParams = positiveIntParam(request, s"$parameterPrefix.page")
      .map(n => (s"$parameterPrefix.page" -> n.toString)).toSeq
    val sizeParams = positiveIntParam(request, s"$parameterPrefix.pageSize")
      .map(n => (s"$parameterPrefix.pageSize" -> math.min(n, 200).toString)).toSeq
    val sortParams = Option(request.getParameter(s"$parameterPrefix.sort"))
      .filter(validSortColumns.contains) match {
      case Some(col) =>
        val desc = Option(request.getParameter(s"$parameterPrefix.desc")).contains("true")
        Seq(s"$parameterPrefix.sort" -> col, s"$parameterPrefix.desc" -> desc.toString)
      case None => Seq.empty
    }
    pageParams ++ sizeParams ++ sortParams
  }

  def normalizedShuffleIdParam(request: HttpServletRequest): Option[Int] =
    Option(request.getParameter("sparkShuffleId")).map(_.trim).filter(_.nonEmpty).flatMap {
      v => Try(v.toInt).toOption.filter(_ >= 0)
    }

  def hasShuffleIdFilterParam(request: HttpServletRequest): Boolean =
    Option(request.getParameter("sparkShuffleId")).exists(_.trim.nonEmpty)

  def noneLastKeyOrdering[A, B](key: A => Option[B])(ord: Ordering[B]): Ordering[A] = {
    def build(inner: Ordering[B]): Ordering[A] =
      new Ordering[A] {
        override def compare(x: A, y: A): Int = (key(x), key(y)) match {
          case (None, None) => 0
          case (None, _) => 1
          case (_, None) => -1
          case (Some(a), Some(b)) => inner.compare(a, b)
        }

        override def reverse: Ordering[A] = build(inner.reverse)
      }
    build(ord)
  }

  def noneLastOrdering[B](ord: Ordering[B]): Ordering[Option[B]] =
    new Ordering[Option[B]] {
      override def compare(a: Option[B], b: Option[B]): Int = (a, b) match {
        case (None, None) => 0
        case (None, _) => 1
        case (_, None) => -1
        case (Some(x), Some(y)) => ord.compare(x, y)
      }

      override def reverse: Ordering[Option[B]] = noneLastOrdering(ord.reverse)
    }

  private def positiveIntParam(request: HttpServletRequest, name: String): Option[Int] =
    Option(request.getParameter(name)).flatMap(v => Try(v.toInt).toOption).filter(_ > 0)
}
