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

import scala.xml.{Node, Unparsed}

/**
 * Self-contained collapsible section markup and JavaScript shared by all Celeborn UI sections.
 *
 * Does not depend on Spark's global `collapseTable` (removed in Spark 4.2) nor on Bootstrap's
 * collapse plugin, so the same markup and script behave identically on Spark 3.x, 4.0, 4.1 and
 * 4.2. Section identifiers are passed only via `data-*` attributes; the script text is a fixed
 * constant containing no interpolated values.
 */
private[ui] object CelebornUiCollapsible {

  def render(
      sectionId: String,
      title: String,
      open: Boolean,
      forceOpen: Boolean = false,
      titleSuffix: Seq[Node] = Seq.empty,
      note: Seq[Any] = Seq.empty)(content: => Seq[Node]): Seq[Node] = {
    val storageKey = s"celeborn.collapse.$sectionId"
    val arrowClass = if (open) "arrow-open" else "arrow-closed"
    val bodyClass = if (open) "collapsible-table" else "collapsible-table collapsed"
    val bodyStyle = if (open) "" else "display:none;"
    <div class="celeborn-collapsible-section" data-section-id={sectionId}>
      <h4 class="collapse-table celeborn-collapse-toggle" style="cursor: pointer;"
          data-collapse-target={sectionId}
          data-collapse-key={storageKey}
          data-default-open={open.toString}
          data-force-open={forceOpen.toString}
          aria-expanded={open.toString}>
        <span class={s"collapse-table-arrow $arrowClass"} style="margin-right: 4px;"></span><a>{
      title
    }</a>{titleSuffix}
      </h4>
      {note.map(n => <p class="text-muted">{n.toString}</p>)}
      <div id={sectionId} class={bodyClass} style={bodyStyle}>{content}</div>
    </div>
  }

  /** Fixed script appended once at the bottom of the Celeborn page. */
  def script(): Seq[Node] =
    Seq(<script>{Unparsed(scriptText)}</script>)

  // eslint-disable-next-line
  private val scriptText: String =
    """
(function () {
  function bodyOf(toggle) {
    var id = toggle.getAttribute('data-collapse-target');
    return id ? document.getElementById(id) : null;
  }
  function isOpen(toggle) {
    var body = bodyOf(toggle);
    return body ? body.style.display !== 'none' : true;
  }
  function applyState(toggle, open, persist) {
    var body = bodyOf(toggle);
    if (!body) return;
    body.style.display = open ? '' : 'none';
    var cls = body.className;
    cls = cls.replace(/\s*collapsed\b/g, '');
    if (!open) cls = cls + ' collapsed';
    body.className = cls;
    var arrows = toggle.getElementsByClassName('collapse-table-arrow');
    for (var i = 0; i < arrows.length; i++) {
      arrows[i].className = open ? 'collapse-table-arrow arrow-open' : 'collapse-table-arrow arrow-closed';
    }
    toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    if (persist !== false) {
      var key = toggle.getAttribute('data-collapse-key');
      if (key) {
        try { window.localStorage.setItem(key, open ? 'open' : 'closed'); } catch (e) {}
      }
    }
  }
  function expandBodyElement(el) {
    var node = el;
    while (node && node !== document.body) {
      if (node.className && typeof node.className === 'string' &&
          node.className.indexOf('celeborn-collapsible-section') >= 0) {
        var toggles = node.getElementsByClassName('celeborn-collapse-toggle');
        if (toggles.length > 0 && !isOpen(toggles[0])) applyState(toggles[0], true, true);
        return;
      }
      node = node.parentNode;
    }
  }
  function openHashTarget(scroll) {
    var hash = window.location.hash ? window.location.hash.substring(1) : '';
    if (!hash) return false;
    var id = hash;
    try { id = decodeURIComponent(hash); } catch (e) {}
    var target = document.getElementById(id);
    if (!target) return false;
    expandBodyElement(target);
    if (scroll && target.scrollIntoView) target.scrollIntoView();
    return true;
  }
  function init() {
    var toggles = document.getElementsByClassName('celeborn-collapse-toggle');
    for (var i = 0; i < toggles.length; i++) {
      (function (toggle) {
        var force = toggle.getAttribute('data-force-open') === 'true';
        var key = toggle.getAttribute('data-collapse-key');
        var stored = null;
        try { stored = key ? window.localStorage.getItem(key) : null; } catch (e) {}
        if (force) {
          applyState(toggle, true, true);
        } else if (stored === 'open' || stored === 'closed') {
          applyState(toggle, stored === 'open', false);
        } else {
          applyState(toggle, isOpen(toggle), false);
        }
        toggle.addEventListener('click', function (ev) {
          ev.preventDefault();
          applyState(toggle, !isOpen(toggle), true);
        }, false);
      })(toggles[i]);
    }
    var expandAll = document.getElementById('celeborn-expand-all');
    if (expandAll) {
      expandAll.addEventListener('click', function (ev) {
        ev.preventDefault();
        var all = document.getElementsByClassName('celeborn-collapse-toggle');
        for (var i = 0; i < all.length; i++) applyState(all[i], true, true);
      }, false);
    }
    var collapseAll = document.getElementById('celeborn-collapse-all');
    if (collapseAll) {
      collapseAll.addEventListener('click', function (ev) {
        ev.preventDefault();
        var all = document.getElementsByClassName('celeborn-collapse-toggle');
        for (var i = 0; i < all.length; i++) applyState(all[i], false, true);
      }, false);
    }
    var root = document.getElementById('celeborn-page-root') || document.body;
    var links = root.getElementsByTagName('a');
    for (var j = 0; j < links.length; j++) {
      (function (link) {
        var href = link.getAttribute('href');
        if (href && href.charAt(0) === '#' && href.length > 1) {
          link.addEventListener('click', function (ev) {
            ev.preventDefault();
            var targetId = href.substring(1);
            try { targetId = decodeURIComponent(targetId); } catch (e) {}
            var target = document.getElementById(targetId);
            if (target) {
              expandBodyElement(target);
              if (target.scrollIntoView) target.scrollIntoView();
              try {
                if (window.history && window.history.replaceState) {
                  window.history.replaceState(null, '', '#' + targetId);
                }
              } catch (err) {}
            }
          }, false);
        }
      })(links[j]);
    }
    openHashTarget(true);
  }
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init, false);
  } else {
    init();
  }
})();
"""
}
