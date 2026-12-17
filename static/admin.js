function streamToOutput(url, outputEl, formData) {
    outputEl.style.display = 'block';
    outputEl.textContent = 'Initializing...\n';

    fetch(url, {
        method: 'POST',
        body: formData,
        redirect: 'error',
        headers: {
            'X-CSRF-Token': formData.get('csrf_token')
        }
    })
        .then(response => {
            if (!response.ok) {
                outputEl.textContent = response.status === 400 ? 'Invalid import input.' :
                    'Import failed (HTTP ' + response.status + ').';
                return;
            }
            const reader = response.body.getReader();
            const decoder = new TextDecoder();

            function read() {
                return reader.read().then(({ done, value }) => {
                    if (done) {
                        outputEl.textContent += '\n--- End of Stream ---';
                        return;
                    }
                    const text = decoder.decode(value, {stream: true});
                    outputEl.textContent += text;
                    outputEl.scrollTop = outputEl.scrollHeight;
                    return read();
                });
            }
            return read();
        })
        .catch(() => {
            outputEl.textContent += "\nConnection lost. Check the results before retrying.";
        });
}

document.querySelectorAll('form[data-output]').forEach(form => {
    form.addEventListener('submit', event => {
        event.preventDefault();
        streamToOutput(form.action, document.getElementById(form.dataset.output), new FormData(form));
    });
});
