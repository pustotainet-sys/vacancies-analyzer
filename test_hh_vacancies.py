from unittest.mock import Mock

import pytest

import hh_vacancies


@pytest.mark.parametrize(
    ("page_ids", "max_items", "expected_positions", "expected_pages"),
    [
        pytest.param(
            [["1", "2"], ["2", "3"]], 3, [(0, 0), (0, 1), (1, 1)], [0, 1],
            id="overlapping-pages-fill-limit",
        ),
        pytest.param(
            [["1", "1"], ["2", "3"]], 2, [(0, 0), (1, 0)], [0, 1],
            id="duplicate-first-page-continues-search",
        ),
        pytest.param(
            [["1", "2"], ["1", "2"], ["3", "4"]], 3, [(0, 0), (0, 1), (2, 0)], [0, 1, 2],
            id="page-without-new-vacancies-does-not-stop-search",
        ),
        pytest.param(
            [["2", "1"], ["3", "2"]], None, [(0, 0), (0, 1), (1, 0)], [0, 1],
            id="no-limit-keeps-original-order",
        ),
        pytest.param(
            [["1", 2], [1, "2"], ["3"]], 0, [(0, 0), (0, 1), (2, 0)], [0, 1, 2],
            id="zero-limit-and-numeric-ids",
        ),
        pytest.param(
            [[None, "", " ", False, []], [None, "", " ", False, []]], None,
            [(page, offset) for page in range(2) for offset in range(5)], [0, 1],
            id="unusable-ids-do-not-hide-listings",
        ),
        pytest.param(
            [["1", "2"], ["3", "4"]], 1, [(0, 0)], [0],
            id="stop-after-enough-unique-vacancies",
        ),
    ],
)
def test_fetch_vacancies_deduplicates_ids_before_limit(
    monkeypatch, page_ids, max_items, expected_positions, expected_pages,
):
    # Arrange
    pages = [
        [
            {"name": f"Вакансия {page}:{offset}", **({"id": vacancy_id} if vacancy_id is not None else {})}
            for offset, vacancy_id in enumerate(identifiers)
        ]
        for page, identifiers in enumerate(page_ids)
    ]
    api_total_found = 123
    fetch_page = Mock(side_effect=[
        {"found": api_total_found, "pages": len(pages), "items": items} for items in pages
    ])
    monkeypatch.setattr(hh_vacancies, "fetch_page", fetch_page)
    monkeypatch.setattr(hh_vacancies.time, "sleep", lambda _seconds: None)

    # Act
    vacancies, total_found = hh_vacancies.fetch_vacancies(
        object(), "python", "all", max(map(len, pages)), max_items,
    )

    # Assert
    expected_vacancies = [pages[page][offset] for page, offset in expected_positions]
    requested_pages = [call.args[2] for call in fetch_page.call_args_list]
    assert vacancies == expected_vacancies, (
        f"ожидались вакансии {expected_vacancies}, получены {vacancies}"
    )
    assert requested_pages == expected_pages, (
        f"ожидались страницы {expected_pages}, запрошены {requested_pages}"
    )
    assert total_found == api_total_found, (
        f"ожидался счётчик API {api_total_found}, получен {total_found}"
    )
