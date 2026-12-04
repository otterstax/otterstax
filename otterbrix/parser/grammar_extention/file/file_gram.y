/*-------------------------------------------------------------------------
 *
 * file_gram.y
 *      Grammar for the file (local-filesystem) parser extension.
 *
 * A self-contained, reentrant bison parser with its own `fileyy` prefix, fully
 * isolated from the main `base_yy` grammar. It builds its OWN AST
 * (file_ext::file_stmt) and wraps the root in an ExtensionNode envelope.
 *
 * Recognised statements (the embedded SELECT of COPY is stripped by the parse
 * driver before this grammar runs, and re-attached afterwards):
 *
 *   CREATE EXTERNAL TABLE [[[connection.]database.]schema.]table WITH ( location = '/path', format = '...' )
 *   COPY TO '/path' [ WITH ( format = '...' ) ]
 *
 *-------------------------------------------------------------------------
 */

%code requires {
    #include <memory_resource>
    #include "file_ast.hpp"
    #include <components/sql/parser/nodes/parsenodes.h>
}

%code {
    /* Defined by the flex scanner (file_scan.l). */
    int fileyylex(YYSTYPE* yylval_param, void* yyscanner);
    void fileyyerror(void* scanner, std::pmr::memory_resource* resource, Node** out, const char* message);
}

%pure-parser
%name-prefix="fileyy"
%parse-param {void* scanner} {std::pmr::memory_resource* resource} {Node** out}
%lex-param   {void* scanner}

%union {
    const char*           str;
    file_ext::file_option* opt;
    file_ext::file_stmt*   stmt;
}

%token <str> IDENT SCONST
%token KW_CREATE KW_EXTERNAL KW_TABLE KW_COPY KW_TO KW_WITH
%token KW_IF KW_NOT KW_EXISTS KW_OR KW_REPLACE

%type <stmt> stmt create_stmt copy_stmt table_name
%type <opt>  opt_list option

%%

input:
    stmt {
        /* The sub-rule actions already wrote the ExtensionNode into *out. */
    }
    ;

stmt:
    create_stmt   { $$ = $1; }
    | copy_stmt   { $$ = $1; }
    ;

/* Tolerate the SQL statement terminator. Tools that drive otterstax through
 * raw SQL files (psql -f, the demo runbook) end statements with ';'; the
 * integration libraries (mysql.connector, psycopg2) strip it before send so
 * they don't notice its absence, but accepting it here keeps both transports
 * happy. */
opt_semicolon:
    /* empty */
    | ';'
    ;

/* One to four parts, as otterbrix names a table: t, s.t, d.s.t, c.d.s.t (a
 * connection's). A fifth part is counted and refused by the parse driver. */
table_name:
    IDENT                   { $$ = file_ext::make_create(resource, $1, nullptr); }
    | table_name '.' IDENT  { $$ = file_ext::append_name($1, $3); }
    ;

/* IF NOT EXISTS and OR REPLACE exclude each other: no rule writes both, so
 * the combination is the syntax error PostgreSQL answers it with. */
create_stmt:
    KW_CREATE KW_EXTERNAL KW_TABLE table_name KW_WITH '(' opt_list ')' opt_semicolon {
        $$ = $4;
        $$->options = $7;
        *out = make_extension_node(resource, "file", $$);
    }
    | KW_CREATE KW_EXTERNAL KW_TABLE KW_IF KW_NOT KW_EXISTS table_name KW_WITH '(' opt_list ')' opt_semicolon {
        $$ = $7;
        $$->options = $10;
        $$->if_not_exists = true;
        *out = make_extension_node(resource, "file", $$);
    }
    | KW_CREATE KW_OR KW_REPLACE KW_EXTERNAL KW_TABLE table_name KW_WITH '(' opt_list ')' opt_semicolon {
        $$ = $6;
        $$->options = $9;
        $$->or_replace = true;
        *out = make_extension_node(resource, "file", $$);
    }
    ;

copy_stmt:
    KW_COPY KW_TO SCONST KW_WITH '(' opt_list ')' opt_semicolon {
        /* WITH (...) is mandatory: it carries the format and keeps this statement
         * distinct from the core parser's bare COPY ... TO. */
        $$ = file_ext::make_copy(resource, $3, $6);
        *out = make_extension_node(resource, "file", $$);
    }
    ;

opt_list:
    option                  { $$ = $1; }
    | opt_list ',' option   { $$ = file_ext::append_option($1, $3); }
    ;

option:
    IDENT '=' SCONST        { $$ = file_ext::make_option(resource, $1, $3); }
    ;

%%

void fileyyerror(void*, std::pmr::memory_resource*, Node**, const char*) {
    /* No diagnostic here — failure is reported via a non-zero fileyyparse() return. */
}
