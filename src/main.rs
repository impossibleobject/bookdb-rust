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

// execute sql query in browser
async fn execute_query(
    State(db): State<Db>,
    Json(request): Json<SqlRequest>,
) -> Result<Json<Value>, axum::http::StatusCode> {
    let sql = request.sql.trim();

    if sql.is_empty() {
        return Err(axum::http::StatusCode::BAD_REQUEST);
    }

    // Execute query and aggregate results into JSON
    let result = db
        .query_one(
            &format!(
                "SELECT COALESCE(json_agg(q), '[]'::json) \
                 FROM ({}) AS q",
                sql
            ),
            &[],
        )
        .await
        .map_err(|e| {
            eprintln!("SQL error: {}", e);
            axum::http::StatusCode::BAD_REQUEST
        })?;

    let json: Value = result.get(0);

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
        .route("/api/books", get(list_books).post(create_book))
        .route("/api/books/{id}", put(update_book).delete(delete_book))
        .route("/api/books/{id}/cover", post(upload_cover))
        .nest_service("/covers", ServeDir::new("covers"))
        .with_state(db);

    // Start server
    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let listener = TcpListener::bind(addr).await?;

    println!("Bookpedia running at http://localhost:3000");

    axum::serve(listener, app).await?;



    Ok(())
}
