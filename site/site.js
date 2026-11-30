// Command reference filter: matches command names and group names.
(function () {
  var input = document.getElementById("filter");
  if (!input) return;
  var rows = Array.prototype.slice.call(document.querySelectorAll("tr[data-name]"));
  var groups = Array.prototype.slice.call(document.querySelectorAll("tr[data-group]"));
  var count = document.getElementById("filter-count");

  function apply() {
    var q = input.value.trim().toLowerCase();
    var shown = 0;
    rows.forEach(function (row) {
      var match = !q || row.dataset.name.indexOf(q) !== -1 || row.dataset.groupName.indexOf(q) !== -1;
      row.hidden = !match;
      if (match) shown++;
    });
    // Hide group headings with no visible commands.
    groups.forEach(function (head) {
      var next = head.nextElementSibling, any = false;
      while (next && !next.hasAttribute("data-group")) {
        if (!next.hidden) { any = true; break; }
        next = next.nextElementSibling;
      }
      head.hidden = !any;
    });
    count.textContent = q ? shown + " matching" : rows.length + " commands";
  }

  input.addEventListener("input", apply);
  var initial = new URLSearchParams(location.search).get("q");
  if (initial) input.value = initial;
  apply();
})();
