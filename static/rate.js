loadVideoPlayer(document.currentScript.dataset.videoId);

document.addEventListener('DOMContentLoaded', function() {
    const genreInput = document.getElementById('genre');

    // Show all genre options even when the field is prefilled.
    if (genreInput) {
        genreInput.addEventListener('focus', function() {
            this.dataset.original = this.value;
            this.value = '';
        });
        genreInput.addEventListener('blur', function() {
            if (!this.value && this.dataset.original) {
                this.value = this.dataset.original;
            }
        });
    }
});
