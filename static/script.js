document.addEventListener('DOMContentLoaded', function() {
    const navigation = document.querySelector('.nav-select');
    if (navigation) navigation.addEventListener('change', () => location.assign(navigation.value));
    document.querySelectorAll('[data-confirm]').forEach(button => {
        button.form.addEventListener('submit', event => {
            if (!window.confirm(button.dataset.confirm)) event.preventDefault();
        });
    });

    document.querySelectorAll('select.unrated').forEach(select => {
        let interactedWithMouse = false;
        // For mouse users, detect the click to open the dropdown
        select.addEventListener('mousedown', function() {
            interactedWithMouse = true;
        });
        // For keyboard users, or when the value is actually changed by any means
        select.addEventListener('change', function() {
            this.classList.remove('unrated');
        });
        // When the dropdown is closed, check if it was opened by mouse
        select.addEventListener('blur', function() {
            if (interactedWithMouse) {
                this.classList.remove('unrated');
            }
        });
    });
});

function loadVideoPlayer(videoId, options = {}) {
    if (!videoId || !document.getElementById('player')) return;
    window.onYouTubeIframeAPIReady = function() {
        window.player = new YT.Player('player', {
            height: '390',
            width: '640',
            videoId,
            playerVars: {playsinline: 1, autoplay: options.autoplay ? 1 : 0},
            events: options.onError ? {onError: options.onError} : {}
        });
    };
    const tag = document.createElement('script');
    tag.src = 'https://www.youtube.com/iframe_api';
    document.head.appendChild(tag);
}
