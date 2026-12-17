document.addEventListener('DOMContentLoaded', function() {
    const table = document.getElementById('db-table');
    if (!table) {
        return;
    }

    const tbody = table.querySelector('tbody');
    const headers = Array.from(table.querySelectorAll('th.sortable'));
    const rows = Array.from(tbody.querySelectorAll('tr'));
    const tableWrapper = document.querySelector('.data-table-wrapper--scroll');
    const topScrollbar = document.querySelector('.data-table-scrollbar');
    const topScrollbarInner = topScrollbar ? topScrollbar.querySelector('.data-table-scrollbar__inner') : null;
    const filterInput = document.getElementById('db-filter');
    const clearButton = document.querySelector('.db-filter-clear');

    const numericRegex = /^-?\d+(\.\d+)?$/;
    let isSyncingScroll = false;

    const getCellValue = (row, index) => {
        const cell = row.children[index];
        if (!cell) {
            return '';
        }
        const raw = cell.dataset.sort || cell.textContent || '';
        return raw.trim();
    };

    const syncScroll = (source, target) => {
        if (isSyncingScroll) {
            return;
        }
        isSyncingScroll = true;
        target.scrollLeft = source.scrollLeft;
        requestAnimationFrame(() => {
            isSyncingScroll = false;
        });
    };

    const updateScrollbar = () => {
        if (!tableWrapper || !topScrollbar || !topScrollbarInner) {
            return;
        }
        const wrapperWidth = tableWrapper.clientWidth;
        table.classList.remove('data-table--compact-cols');
        const naturalWidth = table.scrollWidth;
        const shouldCompact = naturalWidth > wrapperWidth;
        table.classList.toggle('data-table--compact-cols', shouldCompact);
        const tableWidth = table.scrollWidth;
        if (tableWidth > wrapperWidth) {
            topScrollbar.classList.add('is-visible');
            topScrollbarInner.style.width = `${tableWidth}px`;
        } else {
            topScrollbar.classList.remove('is-visible');
            topScrollbarInner.style.width = '0px';
            topScrollbar.scrollLeft = 0;
            tableWrapper.scrollLeft = 0;
        }
    };

    const compareRows = (a, b, index, direction) => {
        const aVal = getCellValue(a, index);
        const bVal = getCellValue(b, index);
        const aIsNum = numericRegex.test(aVal);
        const bIsNum = numericRegex.test(bVal);
        let result = 0;

        if (aIsNum && bIsNum) {
            result = parseFloat(aVal) - parseFloat(bVal);
        } else {
            result = aVal.localeCompare(bVal, undefined, { numeric: true, sensitivity: 'base' });
        }

        return direction === 'asc' ? result : -result;
    };

    const sortTable = (index, direction) => {
        rows.sort((a, b) => compareRows(a, b, index, direction));
        rows.forEach(row => tbody.appendChild(row));
        updateScrollbar();
    };

    headers.forEach((header, index) => {
        header.addEventListener('click', () => {
            const current = header.dataset.sortDir === 'asc' ? 'desc' : 'asc';
            headers.forEach(other => {
                if (other !== header) {
                    delete other.dataset.sortDir;
                    other.setAttribute('aria-sort', 'none');
                }
            });
            header.dataset.sortDir = current;
            header.setAttribute('aria-sort', current === 'asc' ? 'ascending' : 'descending');
            sortTable(index, current);
        });
    });

    const applyFilter = () => {
        const query = filterInput.value.trim().toLowerCase();
        rows.forEach(row => {
            const haystack = (row.dataset.filter || row.textContent || '').toLowerCase();
            row.style.display = haystack.includes(query) ? '' : 'none';
        });
        updateScrollbar();
    };

    const updateClearButton = () => {
        if (!clearButton) {
            return;
        }
        clearButton.classList.toggle('is-visible', filterInput.value.trim().length > 0);
    };

    if (filterInput) {
        filterInput.addEventListener('input', () => {
            applyFilter();
            updateClearButton();
        });
        updateClearButton();
    }

    if (filterInput && clearButton) {
        clearButton.addEventListener('click', () => {
            filterInput.value = '';
            applyFilter();
            updateClearButton();
            filterInput.focus();
        });
    }

    if (tableWrapper && topScrollbar && topScrollbarInner) {
        tableWrapper.addEventListener('scroll', () => syncScroll(tableWrapper, topScrollbar));
        topScrollbar.addEventListener('scroll', () => syncScroll(topScrollbar, tableWrapper));
        window.addEventListener('resize', updateScrollbar);
        updateScrollbar();
    }
});
