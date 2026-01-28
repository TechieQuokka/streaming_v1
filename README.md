# Streaming Server v1

Rust 기반 스트리밍 서버/클라이언트 구현입니다.

## 프로젝트 구조

```
├── client/     # Rust 클라이언트
├── server/     # Rust 서버
└── docs/       # 문서
```

## 문서

- [IMPLEMENTATION_REPORT.md](IMPLEMENTATION_REPORT.md) - 구현 보고서
- [RUST_CLIENT_ANALYSIS.md](RUST_CLIENT_ANALYSIS.md) - Rust 클라이언트 분석

## 요구사항

- Rust 1.70+
- Cargo

## 빌드 및 실행

```bash
# 서버 실행
cd server
cargo run

# 클라이언트 실행
cd client
cargo run
```

## License

MIT License