use anyhow::{Context, Result};
use dotenvy;
use std::{env, error::Error, net::SocketAddr, sync::Arc};
use tokio_postgres::{Client, NoTls};
use postgres;

use axum::{
    Json, Router,
    extract::{Path, Query, State, Multipart},
    http::StatusCode,
    response::Html,
    routing::{get, put, post},
};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::TcpListener;
use tower_http::services::ServeDir;
use std::io::Cursor;
use tokio::fs;

mod migrate_database;

#[derive(Deserialize)]
struct SqlRequest {
    sql: String,
}

// Shared application state
type Db = Arc<Client>;

//corresponding to book table entries
#[derive(Debug, Serialize)]
struct Book {
    id: i64,
    bookpedia_id: Option<i64>,
    bookpedia_cover_id: Option<i64>,
    title: Option<String>,
    author: Option<String>,
    publishing_house: Option<String>,
    series: Option<String>,
    edition: Option<String>,
    format: Option<String>,
    release_date: Option<NaiveDate>,
    publisher: Option<String>,
    genre: Option<String>,
    pages: Option<i32>,
    isbn: Option<String>,
    topics: Option<String>,
    comments: Option<String>,
    summary: Option<String>,
    extra_fields: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct BookInput {
    title: Option<String>,
    author: Option<String>,
    publishing_house: Option<String>,
    series: Option<String>,
    edition: Option<String>,
    format: Option<String>,
    release_date: Option<NaiveDate>,
    publisher: Option<String>,
    genre: Option<String>,
    pages: Option<i32>,
    isbn: Option<String>,
    topics: Option<String>,
    comments: Option<String>,
    summary: Option<String>,
    extra_fields: Option<serde_json::Value>,
}


#[derive(Debug, serde::Serialize)]
struct LoanRecord {
    id: i64,
    book_id: i64,
    borrower_name: Option<String>,
    loan_date: Option<chrono::NaiveDate>,
    returned_at: Option<chrono::NaiveDate>,
}

#[derive(Debug, serde::Deserialize)]
struct NewLoan {
    borrower_name: String,
    loan_date: chrono::NaiveDate,
    returned_at: Option<chrono::NaiveDate>,
}


#[derive(Debug, Deserialize)]
struct SearchQuery {
    q: Option<String>,
    sort_by: Option<String>,
    order: Option<String>,
    search_fields: Option<String>,
}

// Serve browser interface
async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

// Upload and save a book cover
async fn upload_cover(
    State(db): State<Db>,
    Path(id): Path<i64>,
    mut multipart: Multipart,
) -> Result<StatusCode, StatusCode> {

    // Check that the book exists
    let exists = db
        .query_opt(
            "SELECT id FROM books WHERE id = $1",
            &[&id],
        )
        .await
        .map_err(|e| {
            eprintln!("Database error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    if exists.is_none() {
        return Err(StatusCode::NOT_FOUND);
    }


    // Extract uploaded image
    let mut image_data = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?
    {
        if field.name() == Some("image") {
            image_data = Some(
                field
                    .bytes()
                    .await
                    .map_err(|_| StatusCode::BAD_REQUEST)?
            );
            break;
        }
    }
    let image_data = image_data.ok_or(StatusCode::BAD_REQUEST)?;


    // Decode image asynchronously (automatically detects original format)
    let image_bytes = image_data.to_vec();

    let jpeg_data = tokio::task::spawn_blocking(move || {
        let image = image::load_from_memory(&image_bytes)?;
        let resized = image.thumbnail(600, 900);

        let mut output = Cursor::new(Vec::new());
        image::codecs::jpeg::JpegEncoder::new_with_quality(
            &mut output,
            82,
        )
        .encode_image(&resized)?;

        Ok::<Vec<u8>, image::ImageError>(output.into_inner())
    })
    .await
    .map_err(|e| {
        eprintln!("Image processing task failed: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?
    .map_err(|e| {
        eprintln!("Image conversion error: {}", e);
        StatusCode::BAD_REQUEST
    })?;

    // Ensure covers directory exists
    fs::create_dir_all("covers")
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    // Save as covers/ID.jpg
    let file_path = format!("covers/{}.jpg", id);
    tokio::fs::write(&file_path, jpeg_data)
        .await
        .map_err(|e| {
            eprintln!("File write error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(StatusCode::OK)
}

// Retrieve books, optionally filtered by title or author

async fn list_books(
    State(db): State<Db>,
    Query(params): Query<SearchQuery>,
) -> Result<Json<Vec<Book>>, StatusCode> {

    let search = format!("%{}%", params.q.unwrap_or_default());

    // Determine which fields should be searched.
    // Title and author are the defaults.
    let selected_fields: Vec<&str> = params
        .search_fields
        .as_deref()
        .unwrap_or("title,author")
        .split(',')
        .filter_map(|field| match field.trim() {
            "title" => Some("title"),
            "author" => Some("author"),
            "isbn" => Some("isbn"),
            "summary" => Some("summary"),
            "publisher" => Some("publisher"),
            "comments" => Some("comments"),
            _ => None,
        })
        .collect();

    // If no valid fields were supplied, revert to the defaults.
    let selected_fields = if selected_fields.is_empty() {
        vec!["title", "author"]
    } else {
        selected_fields
    };

    // Build the WHERE clause.
    // The column names come exclusively from the whitelist above.
    let where_clause = selected_fields
        .iter()
        .map(|column| format!("COALESCE({}, '') ILIKE $1", column))
        .collect::<Vec<_>>()
        .join(" OR ");

    // Whitelist allowed sort columns
    let sort_column = match params.sort_by.as_deref() {
        Some("title") => "LOWER(title)",
        Some("author") => "LOWER(author)",
        Some("release_date") => "release_date",
        _ => "LOWER(title)",
    };

    // Whitelist sort direction
    let sort_order = match params.order.as_deref() {
        Some("desc") => "DESC",
        _ => "ASC",
    };

    let sql = format!(
        "
        SELECT
            id,
            bookpedia_id,
            bookpedia_cover_id,
            title,
            author,
            publishing_house,
            series,
            edition,
            format,
            release_date,
            publisher,
            genre,
            pages,
            isbn,
            topics,
            comments,
            summary,
            extra_fields
        FROM books
        WHERE ({})
        ORDER BY {} {} NULLS LAST, id ASC
        LIMIT 500
        ",
        where_clause,
        sort_column,
        sort_order
    );

    let rows = db
        .query(&sql, &[&search])
        .await
        .map_err(|e| {
            eprintln!("Database error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let books = rows
        .iter()
        .map(|row| Book {
            id: row.get("id"),
            bookpedia_id: row.get("bookpedia_id"),
            bookpedia_cover_id: row.get("bookpedia_cover_id"),
            title: row.get("title"),
            author: row.get("author"),
            publishing_house: row.get("publishing_house"),
            series: row.get("series"),
            edition: row.get("edition"),
            format: row.get("format"),
            release_date: row.get("release_date"),
            publisher: row.get("publisher"),
            genre: row.get("genre"),
            pages: row.get("pages"),
            isbn: row.get("isbn"),
            topics: row.get("topics"),
            comments: row.get("comments"),
            summary: row.get("summary"),
            extra_fields: row.get("extra_fields"),
        })
        .collect();

    Ok(Json(books))
}



// Export all books matching the normal text-search filters (no display limit).
async fn export_search_books(
    State(db): State<Db>,
    Query(params): Query<SearchQuery>,
) -> Result<Json<Vec<Book>>, StatusCode> {

    let search = format!("%{}%", params.q.unwrap_or_default());

    // Determine which fields should be searched.
    // Title and author are the defaults.
    let selected_fields: Vec<&str> = params
        .search_fields
        .as_deref()
        .unwrap_or("title,author")
        .split(',')
        .filter_map(|field| match field.trim() {
            "title" => Some("title"),
            "author" => Some("author"),
            "isbn" => Some("isbn"),
            "summary" => Some("summary"),
            "publisher" => Some("publisher"),
            "comments" => Some("comments"),
            _ => None,
        })
        .collect();

    // If no valid fields were supplied, revert to the defaults.
    let selected_fields = if selected_fields.is_empty() {
        vec!["title", "author"]
    } else {
        selected_fields
    };

    // Build the WHERE clause.
    // The column names come exclusively from the whitelist above.
    let where_clause = selected_fields
        .iter()
        .map(|column| format!("COALESCE({}, '') ILIKE $1", column))
        .collect::<Vec<_>>()
        .join(" OR ");

    // Whitelist allowed sort columns
    let sort_column = match params.sort_by.as_deref() {
        Some("title") => "LOWER(title)",
        Some("author") => "LOWER(author)",
        Some("release_date") => "release_date",
        _ => "LOWER(title)",
    };

    // Whitelist sort direction
    let sort_order = match params.order.as_deref() {
        Some("desc") => "DESC",
        _ => "ASC",
    };

    let sql = format!(
        "
        SELECT
            id,
            bookpedia_id,
            bookpedia_cover_id,
            title,
            author,
            publishing_house,
            series,
            edition,
            format,
            release_date,
            publisher,
            genre,
            pages,
            isbn,
            topics,
            comments,
            summary,
            extra_fields
        FROM books
        WHERE ({})
        ORDER BY {} {} NULLS LAST, id ASC
        
        ",
        where_clause,
        sort_column,
        sort_order
    );

    let rows = db
        .query(&sql, &[&search])
        .await
        .map_err(|e| {
            eprintln!("Database error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let books = rows
        .iter()
        .map(|row| Book {
            id: row.get("id"),
            bookpedia_id: row.get("bookpedia_id"),
            bookpedia_cover_id: row.get("bookpedia_cover_id"),
            title: row.get("title"),
            author: row.get("author"),
            publishing_house: row.get("publishing_house"),
            series: row.get("series"),
            edition: row.get("edition"),
            format: row.get("format"),
            release_date: row.get("release_date"),
            publisher: row.get("publisher"),
            genre: row.get("genre"),
            pages: row.get("pages"),
            isbn: row.get("isbn"),
            topics: row.get("topics"),
            comments: row.get("comments"),
            summary: row.get("summary"),
            extra_fields: row.get("extra_fields"),
        })
        .collect();

    Ok(Json(books))
}




// Export every row in the books table for a complete BibTeX library export.
async fn export_books(
    State(db): State<Db>,
) -> Result<Json<Vec<Book>>, StatusCode> {
    let rows = db
        .query(
            "SELECT id, bookpedia_id, bookpedia_cover_id, title, author, \
             publishing_house, series, edition, format, release_date, publisher, \
             genre, pages, isbn, topics, comments, summary, extra_fields \
             FROM books ORDER BY id ASC",
            &[],
        )
        .await
        .map_err(|e| {
            eprintln!("Database error while exporting books: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let books = rows
        .iter()
        .map(|row| Book {
            id: row.get("id"),
            bookpedia_id: row.get("bookpedia_id"),
            bookpedia_cover_id: row.get("bookpedia_cover_id"),
            title: row.get("title"),
            author: row.get("author"),
            publishing_house: row.get("publishing_house"),
            series: row.get("series"),
            edition: row.get("edition"),
            format: row.get("format"),
            release_date: row.get("release_date"),
            publisher: row.get("publisher"),
            genre: row.get("genre"),
            pages: row.get("pages"),
            isbn: row.get("isbn"),
            topics: row.get("topics"),
            comments: row.get("comments"),
            summary: row.get("summary"),
            extra_fields: row.get("extra_fields"),
        })
        .collect();

    Ok(Json(books))
}

//add book to db via browser
async fn create_book(
    State(db): State<Db>,
    Json(book): Json<BookInput>,
) -> Result<Json<Book>, StatusCode> {
    let title = book
        .title
        .filter(|t| !t.trim().is_empty())
        .ok_or(StatusCode::BAD_REQUEST)?;


    let extra_fields = book.extra_fields.unwrap_or_else(|| serde_json::json!({}));

    let row = db
        .query_one(
            "
        INSERT INTO books (
            bookpedia_id,
            bookpedia_cover_id,
            title,
            author,
            publishing_house,
            series,
            edition,
            format,
            release_date,
            publisher,
            genre,
            pages,
            isbn,
            topics,
            comments,
            summary,
            extra_fields
        )
        VALUES (NULL, NULL, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        RETURNING
            id,
            bookpedia_id,
            bookpedia_cover_id,
            title,
            author,
            publishing_house,
            series,
            edition,
            format,
            release_date,
            publisher,
            genre,
            pages,
            isbn,
            topics,
            comments,
            summary,
            extra_fields
        ",
            &[
                &title,
                &book.author,
                &book.publishing_house,
                &book.series,
                &book.edition,
                &book.format,
                &book.release_date,
                &book.publisher,
                &book.genre,
                &book.pages,
                &book.isbn,
                &book.topics,
                &book.comments,
                &book.summary,
                &extra_fields,
            ],
        )
        .await
        .map_err(|e| {
            eprintln!("Insert error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    Ok(Json(Book {
        id: row.get("id"),
        bookpedia_id: row.get("bookpedia_id"),
        bookpedia_cover_id: row.get("bookpedia_cover_id"),
        title: row.get("title"),
        author: row.get("author"),
        publishing_house: row.get("publishing_house"),
        series: row.get("series"),
        edition: row.get("edition"),
        format: row.get("format"),
        release_date: row.get("release_date"),
        publisher: row.get("publisher"),
        genre: row.get("genre"),
        pages: row.get("pages"),
        isbn: row.get("isbn"),
        topics: row.get("topics"),
        comments: row.get("comments"),
        summary: row.get("summary"),
        extra_fields: row.get("extra_fields"),
    }))
}


// Update existing book via browser
async fn update_book(
    State(db): State<Db>,
    Path(id): Path<i64>,
    Json(book): Json<BookInput>,
) -> Result<Json<Book>, StatusCode> {
    let title = book
        .title
        .filter(|t| !t.trim().is_empty())
        .ok_or(StatusCode::BAD_REQUEST)?;

    let extra_fields = book.extra_fields.unwrap_or_else(|| serde_json::json!({}));

    let row = db
        .query_opt(
            "
        UPDATE books
        SET 
            title = $1,
            author = $2,
            publishing_house = $3,
            series = $4,
            edition = $5,
            format = $6,
            release_date = $7,
            publisher = $8,
            genre = $9,
            pages = $10,
            isbn = $11,
            topics = $12,
            comments = $13,
            summary = $14,
            extra_fields = $15
        WHERE id = $16
        RETURNING
            id,
            bookpedia_id,
            bookpedia_cover_id,
            title,
            author,
            publishing_house,
            series,
            edition,
            format,
            release_date,
            publisher,
            genre,
            pages,
            isbn,
            topics,
            comments,
            summary,
            extra_fields
        ",
            &[
                &title,
                &book.author,
                &book.publishing_house,
                &book.series,
                &book.edition,
                &book.format,
                &book.release_date,
                &book.publisher,
                &book.genre,
                &book.pages,
                &book.isbn,
                &book.topics,
                &book.comments,
                &book.summary,
                &extra_fields,
                &id,
            ],
        )
        .await
        .map_err(|e| {
            eprintln!("Update error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let row = row.ok_or(StatusCode::NOT_FOUND)?;

    Ok(Json(Book {
        id: row.get("id"),
        bookpedia_id: row.get("bookpedia_id"),
        bookpedia_cover_id: row.get("bookpedia_cover_id"),
        title: row.get("title"),
        author: row.get("author"),
        publishing_house: row.get("publishing_house"),
        series: row.get("series"),
        edition: row.get("edition"),
        format: row.get("format"),
        release_date: row.get("release_date"),
        publisher: row.get("publisher"),
        genre: row.get("genre"),
        pages: row.get("pages"),
        isbn: row.get("isbn"),
        topics: row.get("topics"),
        comments: row.get("comments"),
        summary: row.get("summary"),
        extra_fields: row.get("extra_fields"),
    }))
}


// Delete a book and its cover image
async fn delete_book(
    State(db): State<Db>,
    Path(id): Path<i64>,
) -> Result<StatusCode, StatusCode> {

    // Delete the book from PostgreSQL
    let deleted = db
        .execute(
            "DELETE FROM books WHERE id = $1",
            &[&id],
        )
        .await
        .map_err(|e| {
            eprintln!("Delete database error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    // Check whether a book was actually deleted
    if deleted == 0 {
        return Err(StatusCode::NOT_FOUND);
    }

    // Delete the associated cover image
    let cover_path = format!("covers/{}.jpg", id);

    match fs::remove_file(&cover_path).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            eprintln!("Could not delete cover image: {}", e);
        }
    }

    Ok(StatusCode::NO_CONTENT)
}



async fn get_book_loans(
    axum::extract::State(db): axum::extract::State<Db>,
    axum::extract::Path(book_id): axum::extract::Path<i64>,
) -> Result<
    axum::Json<Vec<LoanRecord>>,
    axum::http::StatusCode
> {
    let rows = db.query(
        r#"
        SELECT id, book_id, borrower_name, loan_date, returned_at
        FROM loan_history
        WHERE book_id = $1
        ORDER BY loan_date DESC NULLS LAST, id DESC
        "#,
        &[&book_id],
    ).await.map_err(|e| {
        eprintln!("Error loading loan history: {}", e);
        axum::http::StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let loans = rows.into_iter().map(|row| LoanRecord {
        id: row.get("id"),
        book_id: row.get("book_id"),
        borrower_name: row.get("borrower_name"),
        loan_date: row.get("loan_date"),
        returned_at: row.get("returned_at"),
    }).collect();

    Ok(axum::Json(loans))
}



async fn create_book_loan(
    axum::extract::State(db): axum::extract::State<Db>,
    axum::extract::Path(book_id): axum::extract::Path<i64>,
    axum::Json(input): axum::Json<NewLoan>,
) -> Result<
    (axum::http::StatusCode, axum::Json<LoanRecord>),
    axum::http::StatusCode
> {
    use axum::http::StatusCode;

    let borrower = input.borrower_name.trim();

    if borrower.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    if let Some(returned) = input.returned_at {
        if returned <= input.loan_date {
            return Err(StatusCode::BAD_REQUEST);
        }
    }

    // Verify that the book exists.
    let book_exists: bool = db.query_one(
        "SELECT EXISTS (SELECT 1 FROM books WHERE id = $1)",
        &[&book_id],
    ).await
        .map_err(|e|{
            eprintln!("Error checking book before loan creation: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .get(0);

    if !book_exists {
        return Err(StatusCode::NOT_FOUND);
    }

    
    // Check for overlapping loan periods.
    let overlap_row = db.query_one(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM loan_history
            WHERE book_id = $1
            AND daterange(
                loan_date,
                COALESCE(returned_at + 1, 'infinity'::date),
                '[)'
            ) &&
            daterange(
                $2::date,
                COALESCE($3::date + 1, 'infinity'::date),
                '[)'
            )
        )
        "#,
        &[&book_id, &input.loan_date, &input.returned_at],
    )
    .await
    .map_err(|e| {
        eprintln!("Loan overlap check failed: {:#?}", e);

        if let Some(db_error) = e.as_db_error() {
            eprintln!("SQLSTATE: {:?}", db_error.code());
            eprintln!("Message: {}", db_error.message());
            eprintln!("Detail: {:?}", db_error.detail());
            eprintln!("Hint: {:?}", db_error.hint());
        }

        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let overlap: bool = overlap_row.get(0);

    if overlap {
        return Err(StatusCode::CONFLICT);
    }


    // Insert a new loan record. PostgreSQL generates its ID.
    let row = db.query_one(
        r#"
        INSERT INTO loan_history
            (source_book_id, book_id, borrower_name, loan_date, returned_at)
        SELECT
            b.bookpedia_id,
            b.id,
            $2,
            $3,
            $4
        FROM books b
        WHERE b.id = $1
        RETURNING id, book_id, borrower_name, loan_date, returned_at
        "#,
        &[
            &book_id,
            &borrower,
            &input.loan_date,
            &input.returned_at,
        ],
    ).await
    .map_err(|e| {
        eprintln!("Error inserting loan: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok((
        StatusCode::CREATED,
        axum::Json(LoanRecord {
            id: row.get("id"),
            book_id: row.get("book_id"),
            borrower_name: row.get("borrower_name"),
            loan_date: row.get("loan_date"),
            returned_at: row.get("returned_at"),
        }),
    ))
}


// Update an existing loan record. The loan must belong to the book in the URL.
async fn update_book_loan(
    axum::extract::State(db): axum::extract::State<Db>,
    axum::extract::Path((book_id, loan_id)): axum::extract::Path<(i64, i64)>,
    axum::Json(input): axum::Json<NewLoan>,
) -> Result<axum::Json<LoanRecord>, axum::http::StatusCode> {
    use axum::http::StatusCode;

    let borrower = input.borrower_name.trim();
    if borrower.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    if let Some(returned) = input.returned_at {
        if returned <= input.loan_date {
            return Err(StatusCode::BAD_REQUEST);
        }
    }

    // Confirm that this loan belongs to this book.
    let loan_exists: bool = db
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM loan_history WHERE id = $1 AND book_id = $2)",
            &[&loan_id, &book_id],
        )
        .await
        .map_err(|e| {
            eprintln!("Error checking loan before update: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .get(0);

    if !loan_exists {
        return Err(StatusCode::NOT_FOUND);
    }

    // Check for overlap with every other loan for this book, excluding this record.
    let overlap: bool = db
        .query_one(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM loan_history
                WHERE book_id = $1
                  AND id <> $4
                  AND daterange(
                      loan_date,
                      COALESCE(returned_at + 1, 'infinity'::date),
                      '[)'
                  ) &&
                  daterange(
                      $2::date,
                      COALESCE($3::date + 1, 'infinity'::date),
                      '[)'
                  )
            )
            "#,
            &[&book_id, &input.loan_date, &input.returned_at, &loan_id],
        )
        .await
        .map_err(|e| {
            eprintln!("Loan overlap check failed during update: {:#?}", e);
            if let Some(db_error) = e.as_db_error() {
                eprintln!("SQLSTATE: {:?}", db_error.code());
                eprintln!("Message: {}", db_error.message());
                eprintln!("Detail: {:?}", db_error.detail());
                eprintln!("Hint: {:?}", db_error.hint());
            }
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .get(0);

    if overlap {
        return Err(StatusCode::CONFLICT);
    }

    let row = db
        .query_opt(
            r#"
            UPDATE loan_history
            SET borrower_name = $3,
                loan_date = $4,
                returned_at = $5
            WHERE id = $1 AND book_id = $2
            RETURNING id, book_id, borrower_name, loan_date, returned_at
            "#,
            &[
                &loan_id,
                &book_id,
                &borrower,
                &input.loan_date,
                &input.returned_at,
            ],
        )
        .await
        .map_err(|e| {
            eprintln!("Error updating loan: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;

    Ok(axum::Json(LoanRecord {
        id: row.get("id"),
        book_id: row.get("book_id"),
        borrower_name: row.get("borrower_name"),
        loan_date: row.get("loan_date"),
        returned_at: row.get("returned_at"),
    }))
}

// Delete a loan only when it belongs to the book in the URL.
async fn delete_book_loan(
    axum::extract::State(db): axum::extract::State<Db>,
    axum::extract::Path((book_id, loan_id)): axum::extract::Path<(i64, i64)>,
) -> Result<axum::http::StatusCode, axum::http::StatusCode> {
    let deleted = db
        .execute(
            "DELETE FROM loan_history WHERE id = $1 AND book_id = $2",
            &[&loan_id, &book_id],
        )
        .await
        .map_err(|e| {
            eprintln!("Error deleting loan: {}", e);
            axum::http::StatusCode::INTERNAL_SERVER_ERROR
        })?;

    if deleted == 0 {
        return Err(axum::http::StatusCode::NOT_FOUND);
    }

    Ok(axum::http::StatusCode::NO_CONTENT)
}




// Execute a user-supplied, read-only SELECT query from the browser.
// This uses a separate database login (POSTGRES_READONLY_URL), not the
// application account used by the normal create/update/delete endpoints.
async fn execute_query(
    Json(request): Json<SqlRequest>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let make_error = |status: StatusCode, message: &str| {
        (status, Json(serde_json::json!({ "error": message })))
    };

    // Permit one optional trailing semicolon. The query is embedded as a
    // subquery below, which also prevents multiple SQL statements.
    let sql = request.sql.trim().trim_end_matches(';').trim();

    if sql.is_empty() {
        return Err(make_error(StatusCode::BAD_REQUEST, "Enter a SQL query."));
    }

    // Only SELECT and WITH queries are accepted. PostgreSQL's read-only
    // transaction below is the actual write protection (including CTEs).
    let first_keyword: String = sql
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();

    if !first_keyword.eq_ignore_ascii_case("SELECT")
        && !first_keyword.eq_ignore_ascii_case("WITH")
    {
        return Err(make_error(
            StatusCode::BAD_REQUEST,
            "Only SELECT or WITH queries are allowed.",
        ));
    }

    let read_only_url = env::var("POSTGRES_READONLY_URL").map_err(|_| {
        make_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SQL search is not configured. Set POSTGRES_READONLY_URL.",
        )
    })?;

    // Open a connection using the dedicated reader account.
    let (mut client, connection) = tokio_postgres::connect(&read_only_url, NoTls)
        .await
        .map_err(|e| {
            eprintln!("Read-only SQL connection failed: {}", e);
            make_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Could not connect to the read-only database account.",
            )
        })?;

    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("Read-only SQL connection error: {}", e);
        }
    });

    // Start an explicit read-only transaction before running user SQL.
    let transaction = client
        .build_transaction()
        .read_only(true)
        .start()
        .await
        .map_err(|e| {
            eprintln!("Could not start read-only SQL transaction: {}", e);
            make_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not start the read-only SQL transaction.",
            )
        })?;

    transaction
        .batch_execute("SET LOCAL statement_timeout = '5s'")
        .await
        .map_err(|e| {
            eprintln!("Could not configure read-only SQL transaction: {}", e);
            make_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not configure the read-only SQL transaction.",
            )
        })?;

    // Return at most 500 rows as a JSON array. The extra newline keeps a
    // trailing SQL line comment from swallowing the closing parenthesis.
    let wrapped_sql = format!(
        "SELECT COALESCE(json_agg(q), '[]'::json) \
         FROM (SELECT * FROM ({}\n) AS user_query LIMIT 500) AS q",
        sql
    );

    let row = transaction.query_one(&wrapped_sql, &[]).await.map_err(|e| {
        eprintln!("Read-only SQL query failed: {}", e);
        make_error(
            StatusCode::BAD_REQUEST,
            "SQL query failed. Check the syntax and the tables available to the reader account.",
        )
    })?;

    let json: Value = row.get(0);

    transaction.commit().await.map_err(|e| {
        eprintln!("Read-only SQL transaction commit failed: {}", e);
        make_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not finish the SQL transaction.",
        )
    })?;

    Ok(Json(json))
}

#[tokio::main] //
async fn main() -> Result<(), Box<dyn Error>> {
    // migrate and verify database from sqlite "Database.bookpd" file (READ ONLY access)
    //to existing postgres database accessed via URL in .env
    dotenvy::dotenv().ok();
    //get postgres url
    let postgres_url = env::var("POSTGRES_URL")
        .context("POSTGRES_URL is missing; create .env")
        .expect("Release")
        .to_string();



    // // run migration of sqlite into postgres
    // let mut target: postgres::Client = postgres::Client::connect(&postgres_url, NoTls)
    //     .context("connecting to PostgreSQL; create the target database first").expect("Release");

    // let bookpd_path = env::var("BOOKPD_PATH").context("BOOKPD_PATH is missing; create .env").expect("Release").to_string();
    // let source = migrate_database::open_sqlite(&bookpd_path).expect("Release");

    // let _ = migrate_database::migrate(&source, &mut target);


    // run browser interface on localhost
    // connect to PostgreSQL
    let (client, connection) = tokio_postgres::connect(&postgres_url, NoTls).await?;
    // Keep the PostgreSQL connection alive
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("PostgreSQL connection error: {}", e);
        }
    });
    let db = Arc::new(client);

    // Configure routes
    let app = Router::new()
        .route("/", get(index))
        .route("/api/books/export", get(export_books))
        .route("/api/books/search-export", get(export_search_books))
        .route("/api/books", get(list_books).post(create_book))
        .route("/api/books/{id}", put(update_book).delete(delete_book))
        .route("/api/books/{id}/loans",get(get_book_loans).post(create_book_loan))
        .route("/api/books/{book_id}/loans/{loan_id}", put(update_book_loan).delete(delete_book_loan))
        .route("/api/books/{id}/cover", post(upload_cover))
        .route("/api/query", post(execute_query))
        .nest_service("/covers", ServeDir::new("covers"))
        .with_state(db);

    // Start server
    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let listener = TcpListener::bind(addr).await?;

    println!("Bookpedia running at http://localhost:3000");

    axum::serve(listener, app).await?;



    Ok(())
}