// Roke theme helpers. A vanilla ES module with no knowledge of any server or kernel: an SSE
// reader over a fetch Response and the few DOM helpers a chat page needs.

/** Reads `text/event-stream` from a fetch Response and calls `handlers[event](parsedData)` per event. */
export async function readEventStream(response, handlers) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let eventType = 'message';
  let data = [];

  function dispatch() {
    if (data.length > 0) {
      const handler = handlers[eventType];

      if (handler) {
        handler(JSON.parse(data.join('\n')));
      }
    }

    eventType = 'message';
    data = [];
  }

  function consume(line) {
    if (line === '') {
      dispatch();
    }
    else if (line.startsWith('event:')) {
      eventType = line.slice(6).trim();
    }
    else if (line.startsWith('data:')) {
      data.push(line.slice(5).replace(/^ /, ''));
    }
  }

  while (true) {
    const { done, value } = await reader.read();

    if (done) {
      break;
    }

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split(/\r?\n/);
    buffer = lines.pop();
    lines.forEach(consume);
  }

  if (buffer !== '') {
    consume(buffer);
  }

  dispatch();
}

/** Creates an element with a class and optional text. */
export function el(tag, className, text) {
  const node = document.createElement(tag);

  if (className) {
    node.className = className;
  }

  if (text !== undefined) {
    node.textContent = text;
  }

  return node;
}

export function scrollToBottom(node) {
  node.scrollTop = node.scrollHeight;
}

/** Grows a textarea with its content, up to `maxHeight` pixels. */
export function autoResize(textarea, maxHeight) {
  textarea.style.height = 'auto';
  textarea.style.height = Math.min(textarea.scrollHeight, maxHeight || 180) + 'px';
}

/** Enter sends, Shift+Enter breaks a line, the button sends, and the textarea resizes as it fills. */
export function bindComposer(textarea, button, onSend) {
  textarea.addEventListener('input', function () {
    autoResize(textarea);
  });

  textarea.addEventListener('keydown', function (event) {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      onSend();
    }
  });

  button.addEventListener('click', onSend);
}

/** Disables the composer while a turn is in flight and refocuses it after. */
export function setBusy(textarea, button, busy) {
  textarea.disabled = busy;
  button.disabled = busy;

  if (!busy) {
    textarea.focus();
  }
}
