mod buffer_response;

pub use buffer_response::FlushBufferResponse;

use crate::{db::schema::StructuredMessage, error::Error, Result};
use futures::Stream;
use std::{
    collections::VecDeque,
    ops::DerefMut,
    pin::Pin,
    task::{Context, Poll},
};

/// A stream of log rows backed by eagerly fetched rows.
///
/// The ClickHouse version streamed rows from a server cursor. SQLite
/// queries are local and the result sets here are JOIN/PART events, so
/// rows are fetched into memory by the query functions and this stream
/// only reproduces the ordering/merging semantics the cursor streams
/// had: flush-buffer messages come first for reversed (newest-first)
/// queries and last otherwise, with limit/offset accounting for the
/// multi-query (long range) variant.
pub struct LogsStream {
    chunks: VecDeque<Vec<StructuredMessage<'static>>>,
}

impl LogsStream {
    pub async fn new_cursor(
        rows: Vec<StructuredMessage<'static>>,
        buffer_response: FlushBufferResponse,
    ) -> Result<Self> {
        if buffer_response.is_empty() && rows.is_empty() {
            return Err(Error::NotFound);
        }

        let mut chunks = VecDeque::new();
        let mut count = 0usize;

        if buffer_response.is_at_start() && !buffer_response.messages.is_empty() {
            count += buffer_response.messages.len();
            chunks.push_back(buffer_response.messages.clone());
        }

        count += rows.len();
        chunks.extend(rows.into_iter().map(|row| vec![row]));

        if !buffer_response.is_at_start() && !buffer_response.is_empty() {
            let tail = match buffer_response.params.limit {
                Some(limit) => buffer_response
                    .messages
                    .into_iter()
                    .take((limit as usize).saturating_sub(count))
                    .collect::<Vec<_>>(),
                None => buffer_response.messages,
            };
            if !tail.is_empty() {
                chunks.push_back(tail);
            }
        }

        Ok(Self { chunks })
    }

    pub fn new_provided(messages: Vec<StructuredMessage<'static>>) -> Result<Self> {
        if messages.is_empty() {
            Err(Error::NotFound)
        } else {
            Ok(Self {
                chunks: VecDeque::from([messages]),
            })
        }
    }

    pub fn new_multi_query(
        row_groups: Vec<Vec<StructuredMessage<'static>>>,
        buffer_response: FlushBufferResponse,
    ) -> Result<Self> {
        let limit = buffer_response.params.limit.map(|value| value as usize);
        let mut offset = buffer_response.params.offset.map(|value| value as usize);

        let mut chunks = VecDeque::new();
        let mut count = 0usize;

        if buffer_response.is_at_start() && !buffer_response.messages.is_empty() {
            count += buffer_response.messages.len();
            chunks.push_back(buffer_response.messages.clone());
        }

        'outer: for group in row_groups {
            for row in group {
                if let Some(limit) = limit {
                    if count >= limit {
                        break 'outer;
                    }
                }
                if let Some(remaining_offset) = offset.as_mut() {
                    if *remaining_offset > 0 {
                        *remaining_offset -= 1;
                        count += 1;
                        continue;
                    }
                }
                count += 1;
                chunks.push_back(vec![row]);
            }
        }

        if !buffer_response.is_at_start() && !buffer_response.is_empty() {
            let tail = match limit {
                Some(limit) => buffer_response
                    .messages
                    .into_iter()
                    .take(limit.saturating_sub(count))
                    .collect::<Vec<_>>(),
                None => buffer_response.messages,
            };
            if !tail.is_empty() {
                chunks.push_back(tail);
            }
        }

        Ok(Self { chunks })
    }
}

impl Stream for LogsStream {
    type Item = Result<Vec<StructuredMessage<'static>>>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.deref_mut().chunks.pop_front().map(Ok))
    }
}
